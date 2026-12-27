//! An engine whose ledger has a row that cannot be read does not start.
//!
//! The row stands for a range that may be archived. An engine that passed over
//! it would read its source from the beginning, or a Kafka partition from where
//! `auto_offset_reset` points, or take for archived what is not. So for every
//! source the real `vtopctl` is run on a ledger with one field of one position
//! damaged by hand:
//!
//! - `process-once` and `run` end with exit status 1, and name the table, the
//!   column and the row, and never the value;
//! - nothing is archived, nothing in the ledger or in the source is changed, and
//!   the consumer group's offset stays;
//! - with the row put right, the next run goes on where the last one ended, and
//!   every line is archived exactly once.
//!
//! The same runs on PostgreSQL, but for Kafka, when `VTOP_TEST_POSTGRES` names a
//! role that may create databases on a throwaway server (`--features postgres`);
//! they drop and create the `vtop_unreadable_*` databases. What a damaged Kafka
//! position does to the reads of that ledger is in `pg_battery`.
//!
//! What the runbook says of a row that is put right by hand is in
//! [`repairs`].
#![cfg(unix)]

#[path = "unreadable_ledger_rows/repairs.rs"]
mod repairs;
#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;

use std::collections::BTreeMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use serde_json::Value;

/// How long a command may take to end: a debug build on a shared runner.
const BOUND: Duration = Duration::from_secs(90);
/// The value of a damaged field. No message may have it.
const DAMAGE: &str = "written by hand";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Source {
    File,
    WholeFile,
    SyslogSpool,
    #[cfg(feature = "kafka")]
    Kafka,
}

impl Source {
    fn name(self) -> &'static str {
        match self {
            Source::File | Source::WholeFile => "file",
            Source::SyslogSpool => "syslog_spool",
            #[cfg(feature = "kafka")]
            Source::Kafka => "kafka",
        }
    }

    /// What `--source` calls it.
    fn argument(self) -> &'static str {
        match self {
            Source::SyslogSpool => "syslog",
            _ => self.name(),
        }
    }

    /// What a start needs of a position.
    fn fields(self) -> &'static [&'static str] {
        match self {
            Source::File | Source::WholeFile | Source::SyslogSpool => &["path", "end_byte"],
            #[cfg(feature = "kafka")]
            Source::Kafka => &["topic", "partition", "consumer_group", "end_offset"],
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum LedgerKind {
    Sqlite,
    Postgres,
}

enum Ledger {
    Sqlite(PathBuf),
    #[cfg(feature = "postgres")]
    Postgres(String),
}

/// A row: its id, its state, and its end as text.
type Row = (String, String, String);

fn block_on<T>(future: impl std::future::Future<Output = T>) -> T {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(future)
}

impl Ledger {
    /// The rows, the last one that was made first.
    fn rows(&self) -> Vec<Row> {
        const ROWS: &str = "SELECT batch_id, state, progress_end_json FROM batches \
                            ORDER BY created_at DESC, batch_id";
        block_on(async {
            match self {
                Ledger::Sqlite(path) => {
                    let url = format!("sqlite://{}", path.display());
                    let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
                    let rows = sqlx::query_as(ROWS).fetch_all(&pool).await.unwrap();
                    pool.close().await;
                    rows
                }
                #[cfg(feature = "postgres")]
                Ledger::Postgres(url) => {
                    let pool = sqlx::PgPool::connect(url).await.unwrap();
                    let rows = sqlx::query_as(ROWS).fetch_all(&pool).await.unwrap();
                    pool.close().await;
                    rows
                }
            }
        })
    }

    /// Write `state` and `end` into the row `id`, as someone who may change a
    /// committed row does.
    fn write(&self, (id, state, end): &Row) {
        let quoted = |text: &str| text.replace('\'', "''");
        let sql = format!(
            "UPDATE batches SET state = '{state}', progress_end_json = '{}' \
             WHERE batch_id = '{}'",
            quoted(end),
            quoted(id)
        );
        let sql = match self {
            Ledger::Sqlite(_) => sql,
            // Two indexes have the end as a number, and refuse text there. A
            // damaged disk does not ask them.
            #[cfg(feature = "postgres")]
            Ledger::Postgres(_) => format!(
                "DROP INDEX IF EXISTS idx_batches_commit_cursor, idx_batches_kafka_max_end; \
                 ALTER TABLE batches DISABLE TRIGGER USER; {sql}; \
                 ALTER TABLE batches ENABLE TRIGGER USER"
            ),
        };
        self.run(sql);
    }

    /// Run `sql` as someone at a console does.
    fn run(&self, sql: String) {
        // `execute_raw` takes literals; a test process is short.
        let sql: &'static str = Box::leak(sql.into_boxed_str());
        block_on(async {
            match self {
                Ledger::Sqlite(path) => {
                    let url = format!("sqlite://{}", path.display());
                    let store = vtop_state::SqliteStateStore::connect(&url).await.unwrap();
                    store.execute_raw(sql).await.unwrap();
                }
                #[cfg(feature = "postgres")]
                Ledger::Postgres(url) => {
                    let store = vtop_state::PgStateStore::connect(url).await.unwrap();
                    store.execute_raw(sql).await.unwrap();
                }
            }
        });
    }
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
    let url = format!("{base}/vtop_unreadable_{name}");
    block_on(async {
        vtop_state::migrate_state_store(&admin).await.unwrap();
        let on = vtop_state::PgStateStore::connect(&admin).await.unwrap();
        for sql in [
            format!("DROP DATABASE IF EXISTS vtop_unreadable_{name}"),
            format!("CREATE DATABASE vtop_unreadable_{name}"),
        ] {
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
    eprintln!("built without the postgres feature; skipping {name} on PostgreSQL");
    None
}

/// librdkafka's mock broker, with the two partitions of `orders`. Only
/// [`repairs`] writes to the second.
#[cfg(feature = "kafka")]
struct Broker {
    cluster: rdkafka::mocking::MockCluster<'static, rdkafka::producer::DefaultProducerContext>,
}

#[cfg(feature = "kafka")]
impl Broker {
    fn new() -> Self {
        let cluster = rdkafka::mocking::MockCluster::new(1).unwrap();
        cluster.create_topic("orders", 2, 1).unwrap();
        Self { cluster }
    }

    fn client(&self) -> rdkafka::ClientConfig {
        let mut config = rdkafka::ClientConfig::new();
        config.set("bootstrap.servers", self.cluster.bootstrap_servers());
        config
    }

    fn produce(&self, partition: i32, lines: &[String]) {
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        let producer: BaseProducer = self.client().create().unwrap();
        for line in lines {
            let record = BaseRecord::<(), str>::to("orders").partition(partition);
            producer.send(record.payload(line.as_str())).unwrap();
        }
        producer.flush(Duration::from_secs(10)).unwrap();
    }

    /// Where the engine's consumer group goes on.
    fn group_offset(&self) -> rdkafka::Offset {
        use rdkafka::consumer::{BaseConsumer, Consumer};
        let mut config = self.client();
        config.set("group.id", "unreadable");
        let consumer: BaseConsumer = config.create().unwrap();
        let mut of = rdkafka::TopicPartitionList::new();
        of.add_partition("orders", 0);
        let of = consumer
            .committed_offsets(of, Duration::from_secs(20))
            .unwrap();
        of.elements()[0].offset()
    }
}

struct Lab {
    source: Source,
    dir: tempfile::TempDir,
    ledger: Ledger,
    config: PathBuf,
    #[cfg(feature = "kafka")]
    broker: Option<Broker>,
    /// How many lines were written.
    written: usize,
}

impl Lab {
    /// `None` when the ledger is PostgreSQL and there is none to test on.
    fn new(kind: LedgerKind, source: Source) -> Option<Self> {
        Self::named(kind, source, &format!("{source:?}").to_lowercase())
    }

    /// `name` is that of its database on PostgreSQL.
    fn named(kind: LedgerKind, source: Source, name: &str) -> Option<Self> {
        let dir = tempfile::tempdir().unwrap();
        let at = dir.path();
        let ledger = match kind {
            LedgerKind::Sqlite => Ledger::Sqlite(at.join("state.db")),
            LedgerKind::Postgres => postgres_ledger(name)?,
        };
        let state_store = match &ledger {
            Ledger::Sqlite(path) => format!("'sqlite://{}'", path.display()),
            #[cfg(feature = "postgres")]
            Ledger::Postgres(url) => {
                use std::os::unix::fs::PermissionsExt;
                // A PostgreSQL URL is taken only from a secret reference.
                let file = at.join("state-store-url");
                std::fs::write(&file, url).unwrap();
                std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
                format!("{{ file: '{}' }}", file.display())
            }
        };
        #[cfg(feature = "kafka")]
        let broker = (source == Source::Kafka).then(Broker::new);
        let input = at.join("app.log");
        let of_files = match source {
            Source::File => "    whole_file: false\n",
            Source::WholeFile => "    whole_file: true\n",
            _ => "",
        };
        let sources = match source {
            Source::File | Source::WholeFile | Source::SyslogSpool => format!(
                "  {}:\n    enabled: true\n    paths: ['{}']\n{of_files}",
                source.name(),
                input.display()
            ),
            #[cfg(feature = "kafka")]
            Source::Kafka => format!(
                "  kafka:\n    enabled: true\n    bootstrap_servers: ['{}']\n    \
                 consumer_group: unreadable\n    topic_include_regex: '^orders$'\n    \
                 auto_offset_reset: earliest\n",
                broker.as_ref().unwrap().cluster.bootstrap_servers()
            ),
        };
        let config = at.join("config.yaml");
        let at = at.display();
        std::fs::write(
            &config,
            format!(
                "engine:\n  name: unreadable-ledger-rows\n  state_store: {state_store}\n  \
                 work_dir: '{at}/work'\n\
                 batching: {{source_poll_wait_ms: 2000}}\n\
                 compression: {{type: none}}\n\
                 checksum: {{algorithm: sha256}}\n\
                 sources:\n{sources}\
                 upload:\n  backend: localfs\n  bucket: telemetry-data\n  \
                 local_path: '{at}/store'\n\
                 partitioning: {{}}\n"
            ),
        )
        .unwrap();
        Some(Self {
            source,
            dir,
            ledger,
            config,
            #[cfg(feature = "kafka")]
            broker,
            written: 0,
        })
    }

    /// Ten new lines in the source.
    fn write(&mut self) {
        let new = self.written..self.written + 10;
        let lines: Vec<String> = new.map(|n| format!("line-{n:04}")).collect();
        self.written += lines.len();
        #[cfg(feature = "kafka")]
        if let Some(broker) = &self.broker {
            broker.produce(0, &lines);
            return;
        }
        let mut file = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.dir.path().join("app.log"))
            .unwrap();
        writeln!(file, "{}", lines.join("\n")).unwrap();
    }

    /// `vtopctl` with these arguments and the lab's configuration. It has to end
    /// by itself.
    fn vtopctl(&self, args: &[&str]) -> Output {
        let log = |name: &str| self.dir.path().join(name);
        let (out, err) = (log("stdout"), log("stderr"));
        let mut command = Command::new(tested_binary::tested_binary(env!("CARGO_BIN_EXE_vtopctl")));
        command
            .args(args)
            .arg("--config")
            .arg(&self.config)
            .stdin(Stdio::null())
            .stdout(std::fs::File::create(&out).unwrap())
            .stderr(std::fs::File::create(&err).unwrap());
        for (name, _) in std::env::vars() {
            if name.starts_with("OTEL_") || name == "RUST_LOG" || name.starts_with("VTOP_") {
                command.env_remove(name);
            }
        }
        let mut child = command.spawn().unwrap();
        let began = Instant::now();
        let status = loop {
            if let Some(status) = child.try_wait().unwrap() {
                break status;
            }
            if began.elapsed() > BOUND {
                child.kill().unwrap();
                child.wait().unwrap();
                let log = std::fs::read_to_string(&err).unwrap();
                panic!("{:?}: {args:?} did not end: {log}", self.source);
            }
            std::thread::sleep(Duration::from_millis(20));
        };
        Output {
            status,
            stdout: std::fs::read(out).unwrap(),
            stderr: std::fs::read(err).unwrap(),
        }
    }

    fn process_once(&self) -> Output {
        self.vtopctl(&["process-once", "--source", self.source.argument()])
    }

    /// The objects of the archive, by path. Without their manifests, their
    /// checksums and the file that marks the archive.
    fn objects(&self) -> BTreeMap<PathBuf, String> {
        let mut objects = BTreeMap::new();
        let mut dirs = vec![self.dir.path().join("store")];
        while let Some(dir) = dirs.pop() {
            for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
                let path = entry.path();
                if path.is_dir() {
                    dirs.push(path);
                    continue;
                }
                let name = entry.file_name().into_string().unwrap();
                let beside = [".json", ".vtopck", ".vtop-archive"];
                if !beside.iter().any(|end| name.ends_with(end)) {
                    let text = std::fs::read_to_string(&path).unwrap();
                    objects.insert(path, text);
                }
            }
        }
        objects
    }

    /// Every line of the archive, as often as it is there.
    fn archived(&self) -> Vec<String> {
        let mut lines: Vec<String> = Vec::new();
        for text in self.objects().values() {
            lines.extend(text.lines().map(str::to_owned));
        }
        lines.sort_unstable();
        lines
    }

    /// Runs until every line is archived, and two more for what may come twice.
    fn archive_all(&self, at: &str) {
        let began = Instant::now();
        let mut more = 2;
        while more > 0 {
            if self.archived().len() >= self.written {
                more -= 1;
            }
            let out = self.process_once();
            assert!(out.status.success(), "{at}: {}", log(&out));
            assert!(began.elapsed() < BOUND, "{at}: {}", log(&out));
        }
        let want: Vec<String> = (0..self.written).map(|n| format!("line-{n:04}")).collect();
        assert_eq!(self.archived(), want, "{at}: not every line exactly once");
    }

    /// What a refused start must not change.
    fn state(&self) -> (Vec<Row>, BTreeMap<PathBuf, String>, String) {
        #[cfg(feature = "kafka")]
        if let Some(broker) = &self.broker {
            let offset = format!("{:?}", broker.group_offset());
            return (self.ledger.rows(), self.objects(), offset);
        }
        let input = std::fs::read_to_string(self.dir.path().join("app.log")).unwrap();
        (self.ledger.rows(), self.objects(), input)
    }
}

fn log(out: &Output) -> String {
    format!(
        "{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

/// Every line of a file, a spool or a partition is archived. Then a field of the
/// position of its last row is damaged, and there are new lines.
fn check(kind: LedgerKind, source: Source) {
    let Some(mut lab) = Lab::new(kind, source) else {
        return;
    };
    lab.write();
    lab.archive_all(&format!("{source:?}, before"));
    lab.write();
    let whole = lab.ledger.rows()[0].clone();
    let (id, _, end) = &whole;
    let mut first = true;
    let mut refuse = |field: &str, value: Option<Value>, state: &str| {
        let case = format!("{source:?}, {field} = {value:?}, {state}");
        let mut damaged: Value = serde_json::from_str(end).unwrap();
        let fields = damaged.as_object_mut().unwrap();
        assert!(fields.remove(field).is_some(), "{case}: {end}");
        if let Some(value) = value {
            fields.insert(field.to_owned(), value);
        }
        lab.ledger
            .write(&(id.clone(), state.to_owned(), damaged.to_string()));
        let before = lab.state();
        let mut outs = vec![lab.process_once()];
        if std::mem::take(&mut first) {
            outs.push(lab.vtopctl(&["run"]));
        }
        for out in outs {
            let said = log(&out);
            assert_eq!(out.status.code(), Some(1), "{case}: {said}");
            let named =
                format!("ledger row {id} cannot be read: table batches, column progress_end_json");
            assert!(said.contains(&named), "{case}: {said}");
            assert!(said.contains(&format!("`{field}`")), "{case}: {said}");
            assert!(!said.contains(DAMAGE), "{case}: the value: {said}");
            assert!(!said.contains("panic"), "{case}: {said}");
        }
        assert_eq!(lab.state(), before, "{case}: a refused start changed it");
        lab.ledger.write(&whole);
    };
    for field in source.fields() {
        refuse(field, None, "source_committed");
    }
    let end_field = source.fields().last().unwrap();
    refuse(end_field, Some(Value::Null), "source_committed");
    refuse(end_field, Some(DAMAGE.into()), "source_committed");
    // A range that has not been archived yet, for all the ledger says.
    refuse(end_field, None, "failed");
    lab.archive_all(&format!("{source:?}, put right"));
}

mod sqlite {
    use super::*;

    #[test]
    fn a_file_whose_row_cannot_be_read_is_not_read_from_its_start() {
        check(LedgerKind::Sqlite, Source::File);
    }

    #[test]
    fn a_whole_file_whose_row_cannot_be_read_is_not_read_from_its_start() {
        check(LedgerKind::Sqlite, Source::WholeFile);
    }

    #[test]
    fn a_spool_whose_row_cannot_be_read_is_not_read_from_its_start() {
        check(LedgerKind::Sqlite, Source::SyslogSpool);
    }

    #[cfg(feature = "kafka")]
    #[test]
    fn a_partition_whose_row_cannot_be_read_is_not_read_from_its_start() {
        check(LedgerKind::Sqlite, Source::Kafka);
    }
}

mod postgres {
    use super::*;

    #[test]
    fn a_file_whose_row_cannot_be_read_is_not_read_from_its_start() {
        check(LedgerKind::Postgres, Source::File);
    }

    #[test]
    fn a_whole_file_whose_row_cannot_be_read_is_not_read_from_its_start() {
        check(LedgerKind::Postgres, Source::WholeFile);
    }

    #[test]
    fn a_spool_whose_row_cannot_be_read_is_not_read_from_its_start() {
        check(LedgerKind::Postgres, Source::SyslogSpool);
    }
}
