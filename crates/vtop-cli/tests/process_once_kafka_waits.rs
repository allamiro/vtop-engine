//! What `vtopctl process-once` prints while a Kafka partition waits (#727).
//!
//! A batch failed, and its range is read again only once the broker says that
//! the topic is still the one it was read from. Until then the partition is
//! not read, and the run found nothing. It printed `no records available`,
//! the line a drain waits for before it deletes the topic.
#![cfg(feature = "kafka")]

#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;
use tested_binary::tested_binary;

use std::path::Path;
use std::process::Command;
use std::time::Duration;

use rdkafka::mocking::MockCluster;
use rdkafka::producer::{BaseProducer, BaseRecord, DefaultProducerContext, Producer};
use vtop_core::state_machine::BatchState;
use vtop_core::types::{ProgressMarker, SourceType, TelemetryFormat};
use vtop_state::StateStore;

const DRAINED: &str = "no records available";

/// librdkafka's mock broker, which does not answer when it is asked for topic
/// ids, with `records` in the one partition of `orders`.
fn broker(records: usize) -> MockCluster<'static, DefaultProducerContext> {
    let cluster = MockCluster::new(1).unwrap();
    cluster.create_topic("orders", 1, 1).unwrap();
    let mut config = rdkafka::ClientConfig::new();
    config.set("bootstrap.servers", cluster.bootstrap_servers());
    let producer: BaseProducer = config.create().unwrap();
    for _ in 0..records {
        let record = BaseRecord::<(), str>::to("orders").partition(0);
        producer.send(record.payload("a record")).unwrap();
    }
    producer.flush(Duration::from_secs(10)).unwrap();
    cluster
}

fn config(root: &Path, brokers: &str) -> std::path::PathBuf {
    let config = root.join("config.yaml");
    let at = root.display();
    std::fs::write(
        &config,
        format!(
            r#"engine:
  name: process-once-kafka-waits
  state_store: 'sqlite://{at}/state.db'
  work_dir: '{at}/work'
batching: {{source_poll_wait_ms: 5000}}
compression: {{type: none}}
checksum: {{algorithm: sha256}}
sources:
  kafka:
    enabled: true
    bootstrap_servers: ['{brokers}']
    consumer_group: drain
    topic_include_regex: '^orders$'
    auto_offset_reset: earliest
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

/// Records 0 to 9 of `orders` failed. They were read under `topic_id`.
async fn failed_range(root: &Path, topic_id: Option<&str>) {
    let (store, id) = open_range(root, "orders", topic_id).await;
    store
        .mark_failed(&id, "the store did not answer")
        .await
        .unwrap();
}

/// The ledger, with a batch of records 0 to 9 of `topic` that was just begun.
async fn open_range(
    root: &Path,
    topic: &str,
    topic_id: Option<&str>,
) -> (vtop_state::SqliteStateStore, String) {
    let url = format!("sqlite://{}", root.join("state.db").display());
    let store = vtop_state::SqliteStateStore::connect(&url).await.unwrap();
    let marker = |end_offset| ProgressMarker::Kafka {
        topic: topic.into(),
        partition: 0,
        start_offset: 0,
        end_offset,
        consumer_group: "drain".into(),
        topic_id: topic_id.map(str::to_owned),
    };
    let now = chrono::Utc::now().to_rfc3339();
    let row = vtop_state::BatchRecord {
        batch_id: format!("{topic}-0-9"),
        tenant: "default".into(),
        source_type: SourceType::Kafka,
        source_name: topic.into(),
        format: TelemetryFormat::Raw,
        state: BatchState::Batching,
        progress_start: marker(0),
        progress_end: marker(9),
        object_uri: None,
        manifest_uri: None,
        object_sha256: None,
        manifest_sha256: None,
        manifest_version_id: None,
        object_size_bytes: None,
        verification_class: None,
        sealed_at: None,
        record_count: Some(10),
        error_message: None,
        owner: None,
        lease_expires_at: None,
        created_at: now.clone(),
        updated_at: now,
        resume: None,
    };
    store.save_batch_state(&row).await.unwrap();
    (store, row.batch_id)
}

/// One run: it exits 0, and what it wrote to stdout and to stderr.
fn process_once(config: &Path, global: &[&str]) -> (String, String) {
    let mut command = Command::new(tested_binary(env!("CARGO_BIN_EXE_vtopctl")));
    command
        .args(global)
        .args(["process-once", "--source", "kafka", "--config"])
        .arg(config);
    for (name, _) in std::env::vars() {
        if name.starts_with("OTEL_") || name == "RUST_LOG" || name == "VTOP_LOG_FORMAT" {
            command.env_remove(name);
        }
    }
    let output = command.output().unwrap();
    let stdout = String::from_utf8(output.stdout).unwrap();
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(output.status.success(), "{stdout}\n{stderr}");
    (stdout, stderr)
}

#[tokio::test]
async fn a_partition_that_waits_for_its_topics_id_is_named_and_is_not_nothing_left() {
    let cluster = broker(20);
    let dir = tempfile::tempdir().unwrap();
    failed_range(dir.path(), Some("Zk3pXK7bTfyqY0v9mQw1ZA")).await;
    let config = config(dir.path(), &cluster.bootstrap_servers());

    let (stdout, log) = process_once(&config, &[]);
    assert!(
        !stdout.contains(DRAINED),
        "nothing left, with a partition that is not read: {stdout}\n{log}"
    );
    assert!(stdout.starts_with("1 Kafka partition(s)"), "{stdout}");
    assert!(stdout.contains("orders[0]"), "{stdout}");
    assert!(
        log.lines().any(|line| line.contains("WARN")
            && line.contains("not read yet")
            && line.contains("Timed out")),
        "the line the message names is in the log: {log}"
    );
    // No answer is not the answer of a broker that has no ids.
    assert!(!log.contains("gave no id for it"), "{log}");

    // With `--json` it goes to stderr, and is a field for whoever reads that.
    let (stdout, log) = process_once(&config, &["--json"]);
    let batches: serde_json::Value = serde_json::from_str(&stdout).unwrap();
    assert_eq!(batches, serde_json::json!([]), "{stdout}");
    assert!(log.contains("orders[0]"), "{log}");
    assert!(log.contains("\"partitions_waiting\":1"), "{log}");
}

/// What the runbook says to do when the broker never gives the id: the same
/// ledger, and a consumer group that was never used. All the log holds is
/// archived, the failed range too, and then the drain ends.
#[tokio::test]
async fn a_consumer_group_never_used_archives_a_range_whose_topic_id_never_comes() {
    let cluster = broker(20);
    let dir = tempfile::tempdir().unwrap();
    failed_range(dir.path(), Some("Zk3pXK7bTfyqY0v9mQw1ZA")).await;
    let config = config(dir.path(), &cluster.bootstrap_servers());
    let (stdout, _) = process_once(&config, &[]);
    assert!(!stdout.contains("committed=true"), "{stdout}");

    let text = std::fs::read_to_string(&config).unwrap();
    let text = text.replace("consumer_group: drain", "consumer_group: never-used");
    std::fs::write(&config, text).unwrap();
    let mut said = String::new();
    for _ in 0..10 {
        let (stdout, _) = process_once(&config, &[]);
        said.push_str(&stdout);
        if stdout.starts_with(DRAINED) {
            break;
        }
    }
    assert!(said.contains(DRAINED), "{said}");
    let records = said.lines().filter(|line| line.contains("committed=true"));
    let records: u64 = records
        .filter_map(|line| line.rsplit_once("records=")?.1.parse::<u64>().ok())
        .sum();
    assert_eq!(records, 20, "{said}");
}

/// The same range recorded without an id has nothing to wait for: it is read
/// again, and then the drain ends.
#[tokio::test]
async fn a_drain_with_no_partition_waiting_ends() {
    let cluster = broker(20);
    let dir = tempfile::tempdir().unwrap();
    failed_range(dir.path(), None).await;
    let config = config(dir.path(), &cluster.bootstrap_servers());
    let mut said = String::new();
    for _ in 0..10 {
        let (stdout, _) = process_once(&config, &[]);
        assert!(!stdout.contains("not read yet"), "{stdout}");
        said.push_str(&stdout);
        if stdout.starts_with(DRAINED) {
            break;
        }
    }
    assert!(said.contains("committed=true"), "{said}");
    assert!(said.contains(DRAINED), "{said}");
}

/// The ledger has a topic that the brokers do not list: it was deleted, or the
/// engine may no longer describe it. Only the log said so. A topic that was
/// deleted on purpose stays away, so the drain ends all the same.
#[tokio::test]
async fn a_topic_the_brokers_do_not_list_is_named_beside_the_line_that_ends_a_drain() {
    let cluster = broker(0);
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = open_range(dir.path(), "payments", None).await;
    for state in [
        BatchState::Sealed,
        BatchState::Compressed,
        BatchState::Checksummed,
        BatchState::ObjectUploaded,
        BatchState::ManifestUploaded,
        BatchState::Verified,
        BatchState::SourceCommitted,
    ] {
        let nothing = vtop_state::BatchPatch::default();
        store
            .update_batch_state(&id, state, &nothing)
            .await
            .unwrap();
    }
    let config = config(dir.path(), &cluster.bootstrap_servers());
    const NOTE: &str = "the brokers do not list 1 Kafka topic(s)";

    // `payments` is not one of the topics to read.
    let (stdout, _) = process_once(&config, &[]);
    assert!(stdout.starts_with(DRAINED), "{stdout}");
    assert!(!stdout.contains(NOTE), "{stdout}");

    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text.replace("^orders$", "^(orders|payments)$")).unwrap();
    let (stdout, log) = process_once(&config, &[]);
    assert!(stdout.starts_with(DRAINED), "{stdout}\n{log}");
    assert!(stdout.contains(NOTE), "{stdout}\n{log}");
    assert!(stdout.contains(": payments. If"), "{stdout}");
    assert!(stdout.contains("what was not archived before that is lost"));
    let (stdout, log) = process_once(&config, &["--json"]);
    assert_eq!(stdout, "[]\n");
    assert!(log.contains(NOTE), "{log}");

    // Listed again, there is nothing to say.
    cluster.create_topic("payments", 1, 1).unwrap();
    let (stdout, _) = process_once(&config, &[]);
    assert!(!stdout.contains("do not list"), "{stdout}");
}

/// A failed range is all that the ledger has of the topic, without a topic id,
/// as from a broker before 2.8.
#[tokio::test]
async fn a_topic_with_only_a_failed_range_is_named_when_the_brokers_do_not_list_it() {
    let cluster = broker(0);
    let dir = tempfile::tempdir().unwrap();
    let (store, id) = open_range(dir.path(), "payments", None).await;
    store
        .mark_failed(&id, "the store did not answer")
        .await
        .unwrap();
    let config = config(dir.path(), &cluster.bootstrap_servers());
    let text = std::fs::read_to_string(&config).unwrap();
    std::fs::write(&config, text.replace("^orders$", "^(orders|payments)$")).unwrap();
    // The second run finds the range as the first one left it.
    for _ in 0..2 {
        let (stdout, log) = process_once(&config, &[]);
        assert!(stdout.starts_with(DRAINED), "{stdout}\n{log}");
        let note = "the brokers do not list 1 Kafka topic(s)";
        assert!(stdout.contains(note), "{stdout}\n{log}");
        assert!(stdout.contains(": payments. If"), "{stdout}");
        let line = "the ledger has ranges of kafka topic(s) that the brokers do not list: payments";
        assert!(log.contains(line), "{log}");
    }
}
