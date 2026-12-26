//! Integration test: Kafka source semantics against a live broker.
//!
//! Runs in CI against a real broker (see the `kafka integration` job), and
//! locally against the docker-compose lab:
//!
//! ```bash
//! docker compose up -d kafka
//! echo "127.0.0.1 kafka" | sudo tee -a /etc/hosts   # advertised listener is kafka:9092
//! VTOP_TEST_KAFKA=kafka:9092 \
//!   cargo test -p vtop-cli --test integration_kafka_to_minio -- --ignored
//! ```
//!
//! The same suite runs through a TLS or SASL listener when the
//! `VTOP_TEST_KAFKA_*` variables of `kafka_broker_env.rs` are set;
//! `scripts/kafka-broker.sh` starts such a broker and prints the variables
//! (#721, docs/install/kafka.md).
//!
//! Why this file matters: the Kafka path had a P0 where every read returned zero
//! records (a `subscribe()` per read forced a rebalance that reseeked to earliest
//! and consumed the whole poll window), so no batch ever sealed and no offset
//! ever committed. CI stayed green throughout, because nothing here talked to a
//! broker — and the pre-existing test only asserted the *shape* of the progress
//! marker, which an empty read also satisfies. It would not have caught the bug
//! even if it had run.
//!
//! So these tests assert the two things that actually failed:
//!   1. a read of a non-empty topic returns records;
//!   2. progress advances ONLY on an explicit post-verification commit.

use vtop_adapters::kafka_source::build_client_config;
use vtop_core::config::KafkaSourceConfig;

// Where the broker is and how to authenticate to it: environment hooks, so the
// same suite runs through a plaintext, TLS or SASL listener (#721).
#[path = "kafka_broker_env.rs"]
mod broker_env;
use broker_env::bootstrap;

/// Run `$op` (an expression ending in `.await` that yields a `Result`),
/// waiting out a group coordinator that is not ready yet (#665): a warm-up
/// error is retried, a little later, until [`COORDINATOR_WARM_UP`] runs out;
/// any other error fails the test at once with `$what`. Every broker call in
/// this file that needs the group coordinator - a read (it asks for the
/// group's committed offsets), a commit, a rewind - goes through this or
/// through [`group_offset`], so a broker that has just started cannot fail a
/// test for a reason that is not the test's.
macro_rules! through_warm_up {
    ($what:expr, $op:expr) => {{
        let deadline = std::time::Instant::now() + COORDINATOR_WARM_UP;
        loop {
            match $op {
                Ok(value) => break value,
                Err(e)
                    if coordinator_warming_up(&format!("{e} {e:?}"))
                        && std::time::Instant::now() < deadline =>
                {
                    eprintln!(
                        "{}: the group coordinator is not ready yet ({e}); retrying",
                        $what
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                }
                Err(e) => panic!("{}: {e}", $what),
            }
        }
    }};
}

fn kafka_cfg(bootstrap: &str, group: &str) -> KafkaSourceConfig {
    let mut cfg = KafkaSourceConfig {
        enabled: true,
        bootstrap_servers: vec![bootstrap.to_string()],
        consumer_group: group.to_string(),
        topic_include_regex: ".*".into(),
        topic_exclude_regex: "^__.*".into(),
        auto_offset_reset: "earliest".into(),
        enable_auto_commit: false,
        security_protocol: None,
        sasl_mechanism: None,
        sasl_username: None,
        sasl_password_env: None,
        ssl_ca_location: None,
        ssl_certificate_location: None,
        ssl_key_location: None,
        ssl_key_password_env: None,
    };
    broker_env::apply(&mut cfg);
    cfg
}

/// Always-on guard: the Kafka client config must never enable auto-commit,
/// independent of any broker. Runs even without Kafka.
#[test]
fn kafka_client_never_auto_commits() {
    let cc = build_client_config(&kafka_cfg("localhost:9092", "vtop-engine-it"))
        .expect("config without secrets builds");
    assert_eq!(cc.get("enable.auto.commit"), Some("false"));
}

// ---------------------------------------------------------------------------
// Live-broker tests. `#[ignore]` so a plain `cargo test` stays hermetic; CI runs
// them explicitly with `-- --ignored` against a seeded broker.
// ---------------------------------------------------------------------------

use std::collections::HashMap;
use vtop_adapters::base::{AdapterReadReport, DiscoveredSource, SourceAdapter, SourceReadOutcome};
use vtop_adapters::KafkaSource;
use vtop_core::types::{ProgressMarker, TelemetryFormat};

/// A unique consumer group per test, so a re-run never inherits offsets from a
/// previous run — which would silently mask a broken read.
fn unique_group(tag: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("vtop-it-{tag}-{nanos}")
}

/// The topic CI seeds with records.
const SEEDED_TOPIC: &str = "it_events";

async fn seeded_topic(adapter: &mut KafkaSource) -> DiscoveredSource {
    let sources = adapter
        .discover_sources()
        .await
        .expect("kafka discovery failed (is the broker up?)");
    sources
        .into_iter()
        .find(|s| s.source_name == SEEDED_TOPIC)
        .unwrap_or_else(|| panic!("expected the CI-seeded topic '{SEEDED_TOPIC}'"))
}

/// THE regression test for the P0: reading a topic that definitely has records
/// must return records. The old test asserted only the marker shape, which an
/// empty read also satisfies — so it would have stayed green through the stall.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn read_returns_records_from_a_non_empty_topic() {
    let mut adapter = KafkaSource::new(
        kafka_cfg(&bootstrap(), &unique_group("read")),
        TelemetryFormat::Cef,
    )
    .unwrap();
    let src = seeded_topic(&mut adapter).await;

    // One read yields one ReadResult per partition it saw. CI seeds a
    // single-partition topic, but a local lab topic may have more, so assert on
    // the AGGREGATE: the stall this test guards against is "no records at all",
    // which is partition-count independent. Testing only reads[0] would let a
    // regression that starves every partition but the first slip through.
    let reads = through_warm_up!(
        "read failed",
        adapter
            .read_batch_candidates(&src, 100, 1 << 20, std::time::Duration::from_secs(10))
            .await
    );

    let total: usize = reads.iter().map(|r| r.records.len()).sum();
    assert!(
        total > 0,
        "read returned ZERO records from a seeded topic - this is exactly the stall \
         the assign()/subscribe() fix addressed"
    );

    // Every returned unit must carry a well-formed Kafka marker, not just the
    // first: each one is independently committed by the engine.
    for read in &reads {
        match &read.progress_end {
            ProgressMarker::Kafka {
                partition,
                start_offset,
                end_offset,
                ..
            } => {
                assert!(*partition >= 0);
                assert!(
                    end_offset >= start_offset,
                    "end_offset {end_offset} must not precede start_offset {start_offset}"
                );
            }
            other => panic!("expected a Kafka marker, got {other:?}"),
        }
    }
}

/// A topic is read whatever it is compressed with. The broker compresses here
/// (`compression.type` of the topic), so the test does not depend on what the
/// client that writes was built with.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_topic_is_read_with_every_compression_codec() {
    for codec in ["gzip", "snappy", "lz4", "zstd"] {
        let topic = fresh_topic_name(codec);
        let _cleanup = create_topic_with(&topic, &[("compression.type", codec)]).await;
        produce(&topic, 50);
        let mut adapter = KafkaSource::new(
            kafka_cfg(&bootstrap(), &unique_group(codec)),
            TelemetryFormat::Cef,
        )
        .unwrap();
        let mut read = Vec::new();
        for _ in 0..5 {
            let reads = through_warm_up!(
                codec,
                adapter
                    .read_batch_candidates(
                        &kafka_source(&topic),
                        50 - read.len(),
                        1 << 20,
                        std::time::Duration::from_secs(5),
                    )
                    .await
            );
            read.extend(reads.into_iter().flat_map(|read| read.records));
            if read.len() == 50 {
                break;
            }
        }
        assert_eq!(read.len(), 50, "{codec}");
        for (i, record) in read.iter().enumerate() {
            let start = format!("CEF:0|VTOP|IT|1.0|{i}|");
            assert!(record.starts_with(start.as_bytes()), "{codec}, record {i}");
        }
    }
}

/// A pass that fills its BYTE budget leaves the record that did not fit
/// unkept; the next pass reads on from it WITHOUT re-assigning the partition.
/// (A record budget, or bytes landing exactly on the budget, stop the pass
/// before the next record is polled: 475 bytes is not a multiple of these
/// 46-to-48-byte records.) A re-assign restarts
/// every partition's fetcher, and on a 64 MiB budget the pass after it often
/// read nothing while the fetch restarted. Nothing is skipped or read twice.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_pass_that_fills_its_budget_reads_on_without_re_assigning() {
    let (topic, _cleanup) = fresh_topic("budget", 30).await;
    let mut cfg = kafka_cfg(&bootstrap(), &unique_group("budget"));
    cfg.topic_include_regex = format!("^{topic}$");
    let mut adapter = KafkaSource::new(cfg, TelemetryFormat::Cef).unwrap();
    let sources = through_warm_up!("discovery", adapter.discover_sources().await);
    let src = sources
        .into_iter()
        .find(|s| s.source_name == topic)
        .expect("the fresh topic is discovered");
    let mut offsets = Vec::new();
    for _ in 0..10 {
        let reads = through_warm_up!(
            "a budgeted pass",
            adapter
                .read_batch_candidates(&src, 1_000, 475, std::time::Duration::from_secs(5))
                .await
        );
        for read in &reads {
            let (
                ProgressMarker::Kafka { start_offset, .. },
                ProgressMarker::Kafka { end_offset, .. },
            ) = (&read.progress_start, &read.progress_end)
            else {
                panic!("a Kafka read carries Kafka markers");
            };
            let bytes: usize = read.records.iter().map(Vec::len).sum();
            assert!(
                bytes <= 475,
                "a pass kept {bytes} bytes over its 475-byte budget"
            );
            offsets.push((*start_offset, *end_offset));
        }
        if offsets.last().is_some_and(|&(_, end)| end == 29) {
            break;
        }
    }
    let mut next = 0;
    for &(start, end) in &offsets {
        assert_eq!(
            start, next,
            "a pass skipped or repeated records: {offsets:?}"
        );
        next = end + 1;
    }
    assert_eq!(
        next, 30,
        "the passes did not reach the end of the topic: {offsets:?}"
    );
    assert_eq!(
        adapter.assignments(),
        1,
        "a pass that filled its budget re-assigned the partitions: {offsets:?}"
    );
}

/// The core invariant on the Kafka path: a fresh consumer group must NOT advance
/// past data merely by reading it. Simulates a crash before VERIFIED.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn reading_alone_does_not_advance_progress() {
    let group = unique_group("nocommit");
    let mut a = KafkaSource::new(kafka_cfg(&bootstrap(), &group), TelemetryFormat::Cef).unwrap();
    let src = seeded_topic(&mut a).await;

    let first = through_warm_up!(
        "read_batch_candidates failed",
        a.read_batch_candidates(&src, 100, 1 << 20, std::time::Duration::from_secs(10))
            .await
    );
    // Aggregate over partitions: the invariant is about data being re-readable
    // anywhere in the topic, not about which partition it landed in.
    let first_total: usize = first.iter().map(|r| r.records.len()).sum();
    assert!(first_total > 0, "precondition: topic has records");
    // Deliberately do NOT commit - the batch never reached VERIFIED.
    drop(a);

    // A new consumer in the same group must re-read the same data, because
    // nothing was ever committed.
    let mut b = KafkaSource::new(kafka_cfg(&bootstrap(), &group), TelemetryFormat::Cef).unwrap();
    let replay = through_warm_up!(
        "read_batch_candidates failed",
        b.read_batch_candidates(&src, 100, 1 << 20, std::time::Duration::from_secs(10))
            .await
    );
    let replay_total: usize = replay.iter().map(|r| r.records.len()).sum();
    assert!(
        replay_total > 0,
        "uncommitted data MUST remain replayable - progress advanced without a commit"
    );
}

/// #96 A1: ONE multiplexed pass over MANY topics must return every topic's
/// records, demuxed so each unit's marker names the topic it actually came
/// from. This is the behaviour the serial per-topic loop was replaced with;
/// mis-demuxing here means topic B's records get archived (and B's offsets
/// committed) under topic A.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn one_pass_reads_many_topics_and_demuxes_by_marker_topic() {
    use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
    use rdkafka::producer::{BaseProducer, BaseRecord, Producer};

    let mut adapter = KafkaSource::new(
        kafka_cfg(&bootstrap(), &unique_group("multiplex")),
        TelemetryFormat::Cef,
    )
    .unwrap();
    let seeded = seeded_topic(&mut adapter).await;

    // A second topic, unique per run so stale offsets from a previous run can
    // never mask a broken demux. Created explicitly — auto-creation is broker
    // configuration this test must not depend on.
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let topic_b = format!("it_multiplex_{nanos}");
    let admin: AdminClient<_> = build_client_config(&kafka_cfg(&bootstrap(), "vtop-it-admin"))
        .unwrap()
        .create()
        .expect("admin client");
    admin
        .create_topics(
            &[NewTopic::new(&topic_b, 1, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .expect("create_topics call failed")
        .pop()
        .expect("one topic result")
        .expect("topic creation failed");

    let producer: BaseProducer = build_client_config(&kafka_cfg(&bootstrap(), "vtop-it-producer"))
        .unwrap()
        .create()
        .expect("producer");
    for i in 0..10 {
        let payload = format!("CEF:0|VTOP|IT|1.0|{i}|Multiplex|3|src=10.0.0.{i}");
        producer
            .send(BaseRecord::<(), str>::to(&topic_b).payload(&payload))
            .expect("enqueue produce");
    }
    producer
        .flush(std::time::Duration::from_secs(10))
        .expect("flush produce");

    let sources = vec![
        seeded.clone(),
        DiscoveredSource {
            source_type: seeded.source_type.clone(),
            source_name: topic_b.clone(),
            format: seeded.format.clone(),
        },
    ];
    let report = through_warm_up!(
        "multiplexed read failed",
        adapter
            .read_all_batch_candidates(&sources, 1000, 1 << 20, std::time::Duration::from_secs(10))
            .await
    );

    assert_eq!(
        report.outcomes.len(),
        sources.len(),
        "one outcome per source"
    );
    assert_eq!(report.failed_ms, 0, "no failure bucket on a healthy pass");
    let mut totals = vec![0usize; sources.len()];
    for outcome in &report.outcomes {
        let src = &sources[outcome.source_index];
        let reads = outcome.result.as_ref().expect("per-source result ok");
        for read in reads {
            let ProgressMarker::Kafka { topic, .. } = &read.progress_end else {
                panic!("expected a Kafka marker");
            };
            // THE demux invariant: every unit routed to a source carries a
            // marker for that source's topic, never another topic's.
            assert_eq!(topic, &src.source_name, "unit demuxed to the wrong source");
            totals[outcome.source_index] += read.records.len();
        }
    }
    // Both topics have data; ONE pass must have fetched from BOTH — a pass
    // that only serves one topic is the serial starvation this replaces.
    assert!(
        totals.iter().all(|&t| t > 0),
        "every seeded topic must yield records in a single pass, got {totals:?}"
    );

    // STICKY-ASSIGNMENT path: a SECOND pass on the same adapter (unchanged
    // topic set) must not re-assign — and must still deliver new data
    // produced after the first pass. This is the pass shape the engine runs
    // in steady state, and the shape that starved when every pass re-assigned
    // (fetcher restart ate the poll window).
    for i in 10..20 {
        let payload = format!("CEF:0|VTOP|IT|1.0|{i}|Multiplex2|3|src=10.0.1.{i}");
        producer
            .send(BaseRecord::<(), str>::to(&topic_b).payload(&payload))
            .expect("enqueue produce (second round)");
    }
    producer
        .flush(std::time::Duration::from_secs(10))
        .expect("flush second round");
    let report2 = through_warm_up!(
        "second multiplexed read failed",
        adapter
            .read_all_batch_candidates(&sources, 1000, 1 << 20, std::time::Duration::from_secs(10))
            .await
    );
    let b_idx = sources
        .iter()
        .position(|s| s.source_name == topic_b)
        .unwrap();
    let second_b: usize = report2.outcomes[b_idx]
        .result
        .as_ref()
        .expect("second-pass outcome ok")
        .iter()
        .map(|r| r.records.len())
        .sum();
    assert!(
        second_b >= 10,
        "second pass on an unchanged assignment must deliver newly produced \
         records (sticky assignment), got {second_b}"
    );

    // Best-effort cleanup; a leaked topic only clutters a long-lived local lab.
    let _ = admin
        .delete_topics(&[topic_b.as_str()], &AdminOptions::new())
        .await;
}

/// Review regression for #140: an oversized record is a failure of its own
/// topic, not of the shared Kafka pass, and it must be delivered again after
/// the operator raises the budget. This exercises both per-source isolation
/// and invalidation of a sticky Offset::Stored assignment.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn oversized_topic_is_isolated_and_retried_after_budget_change() {
    use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
    use rdkafka::producer::{BaseProducer, BaseRecord, Producer};

    let bootstrap = bootstrap();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let oversized_topic = format!("it_oversized_{nanos}");
    let healthy_topic = format!("it_healthy_{nanos}");
    let admin: AdminClient<_> = build_client_config(&kafka_cfg(&bootstrap, "vtop-it-admin"))
        .unwrap()
        .create()
        .expect("admin client");
    admin
        .create_topics(
            &[
                NewTopic::new(&oversized_topic, 1, TopicReplication::Fixed(1)),
                NewTopic::new(&healthy_topic, 1, TopicReplication::Fixed(1)),
            ],
            &AdminOptions::new(),
        )
        .await
        .expect("create_topics call failed")
        .into_iter()
        .for_each(|result| {
            result.expect("topic creation failed");
        });

    let producer: BaseProducer = build_client_config(&kafka_cfg(&bootstrap, "vtop-it-producer"))
        .unwrap()
        .create()
        .expect("producer");
    producer
        .send(BaseRecord::<(), [u8]>::to(&oversized_topic).payload(&[b'x'; 32]))
        .expect("enqueue oversized record");
    producer
        .send(BaseRecord::<(), [u8]>::to(&healthy_topic).payload(b"ok"))
        .expect("enqueue healthy record");
    producer
        .flush(std::time::Duration::from_secs(10))
        .expect("flush produce");

    let sources = vec![
        DiscoveredSource {
            source_type: vtop_core::types::SourceType::Kafka,
            source_name: oversized_topic.clone(),
            format: TelemetryFormat::Cef,
        },
        DiscoveredSource {
            source_type: vtop_core::types::SourceType::Kafka,
            source_name: healthy_topic.clone(),
            format: TelemetryFormat::Cef,
        },
    ];
    let mut adapter = KafkaSource::new(
        kafka_cfg(&bootstrap, &unique_group("oversized-isolation")),
        TelemetryFormat::Cef,
    )
    .unwrap();

    let first = through_warm_up!(
        "one bad topic must not fail the shared pass",
        adapter
            .read_all_batch_candidates(&sources, 100, 16, std::time::Duration::from_secs(10))
            .await
    );
    let oversized_error = first.outcomes[0]
        .result
        .as_ref()
        .expect_err("oversized topic must report a source-local failure");
    assert!(oversized_error
        .to_string()
        .contains("exceeding max_bytes=16"));
    let healthy_records: usize = first.outcomes[1]
        .result
        .as_ref()
        .expect("healthy topic remains returnable")
        .iter()
        .map(|read| read.records.len())
        .sum();
    assert!(
        healthy_records > 0,
        "healthy topic was discarded with its peer"
    );

    let retry = through_warm_up!(
        "retry pass",
        adapter
            .read_all_batch_candidates(&sources, 100, 64, std::time::Duration::from_secs(10))
            .await
    );
    let retried_records: usize = retry.outcomes[0]
        .result
        .as_ref()
        .expect("raised budget accepts the previously rejected topic")
        .iter()
        .map(|read| read.records.len())
        .sum();
    assert_eq!(
        retried_records, 1,
        "oversized record was skipped instead of reassigned from its unadvanced cursor"
    );

    let _ = admin
        .delete_topics(
            &[oversized_topic.as_str(), healthy_topic.as_str()],
            &AdminOptions::new(),
        )
        .await;
}

/// After an explicit commit (what the engine does only once VERIFIED), a new
/// consumer in the same group must resume past the committed offsets rather than
/// re-reading them, or verified batches would be archived twice.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn commit_advances_progress_for_a_new_consumer() {
    let group = unique_group("commit");
    let mut a = KafkaSource::new(kafka_cfg(&bootstrap(), &group), TelemetryFormat::Cef).unwrap();
    let src = seeded_topic(&mut a).await;

    let read = through_warm_up!(
        "read_batch_candidates failed",
        a.read_batch_candidates(&src, 1000, 1 << 20, std::time::Duration::from_secs(10))
            .await
    );
    let read_total: usize = read.iter().map(|r| r.records.len()).sum();
    assert!(read_total > 0, "precondition: topic has records");

    // The step the engine performs ONLY after VERIFIED — once per independently
    // committable unit, since each partition carries its own marker. Committing
    // only the first would leave the rest replayable and the assertion below
    // would (correctly) fail.
    for r in &read {
        through_warm_up!(
            "commit_progress failed",
            a.commit_progress(&r.progress_end).await
        );
    }
    drop(a);

    let mut b = KafkaSource::new(kafka_cfg(&bootstrap(), &group), TelemetryFormat::Cef).unwrap();
    let after = through_warm_up!(
        "read_batch_candidates failed",
        b.read_batch_candidates(&src, 1000, 1 << 20, std::time::Duration::from_secs(5))
            .await
    );
    let after_total: usize = after.iter().map(|r| r.records.len()).sum();
    assert!(
        after_total == 0,
        "committed records were re-delivered ({after_total} records) - the commit did not \
         take effect, which would mean duplicate archiving"
    );
}

// ---------------------------------------------------------------------------
// #614: a stale engine's offset commit. The adapter reads with assign(), so its
// commit carries no group generation and Kafka accepts it from an engine whose
// claim on the batch has moved on. These tests make that commit for real and
// then restart an engine on the ledger, which is what decides where it reads.
// ---------------------------------------------------------------------------

/// Deletes its topic when dropped, so a test's topic is removed whether the
/// test passes or panics - every run creates new uniquely named topics, and
/// leaking them grows the broker's metadata without bound.
struct TopicCleanup(String);

impl Drop for TopicCleanup {
    fn drop(&mut self) {
        use rdkafka::admin::{AdminClient, AdminOptions};
        use rdkafka::client::DefaultClientContext;
        let Ok(admin) =
            build_client_config(&kafka_cfg(&bootstrap(), "vtop-it-admin")).and_then(|cc| {
                cc.create::<AdminClient<DefaultClientContext>>()
                    .map_err(|e| vtop_core::errors::VtopError::Source(e.to_string()))
            })
        else {
            eprintln!("could not build an admin client to delete topic {}", self.0);
            return;
        };
        // The admin future is driven by the client's own thread, so it can be
        // waited on here without the test's runtime - which, on a panic, may
        // be the one unwinding.
        let options =
            AdminOptions::new().operation_timeout(Some(std::time::Duration::from_secs(10)));
        match futures::executor::block_on(admin.delete_topics(&[self.0.as_str()], &options)) {
            Ok(results) => {
                for result in results {
                    if let Err((topic, code)) = result {
                        eprintln!("deleting topic {topic} failed: {code}");
                    }
                }
            }
            Err(e) => eprintln!("deleting topic {} failed: {e}", self.0),
        }
    }
}

/// A unique topic name for `tag`; the topic itself is not created.
fn fresh_topic_name(tag: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("it_{tag}_{nanos}")
}

/// Create the single-partition topic `topic`; it is deleted when the
/// returned guard is dropped.
async fn create_topic(topic: &str) -> TopicCleanup {
    create_topic_with(topic, &[]).await
}

async fn create_topic_with(topic: &str, settings: &[(&str, &str)]) -> TopicCleanup {
    use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};

    let admin: AdminClient<_> = build_client_config(&kafka_cfg(&bootstrap(), "vtop-it-admin"))
        .unwrap()
        .create()
        .expect("admin client");
    let mut new = NewTopic::new(topic, 1, TopicReplication::Fixed(1));
    for (key, value) in settings {
        new = new.set(key, value);
    }
    admin
        .create_topics(&[new], &AdminOptions::new())
        .await
        .expect("create_topics call failed")
        .pop()
        .expect("one topic result")
        .expect("topic creation failed");
    TopicCleanup(topic.to_string())
}

/// A NEW single-partition topic holding `records` records at offsets
/// `0..records`, so every offset a test names is exact. The topic is deleted
/// when the returned guard is dropped.
async fn fresh_topic(tag: &str, records: usize) -> (String, TopicCleanup) {
    use rdkafka::producer::{BaseProducer, BaseRecord, Producer};

    let topic = fresh_topic_name(tag);
    let cleanup = create_topic(&topic).await;
    let producer: BaseProducer = build_client_config(&kafka_cfg(&bootstrap(), "vtop-it-producer"))
        .unwrap()
        .create()
        .expect("producer");
    for i in 0..records {
        let payload = format!("CEF:0|VTOP|IT|1.0|{i}|StaleCommit|3|src=10.0.0.{}", i % 250);
        producer
            .send(BaseRecord::<(), str>::to(&topic).payload(&payload))
            .expect("enqueue produce");
    }
    producer
        .flush(std::time::Duration::from_secs(10))
        .expect("flush produce");
    (topic, cleanup)
}

fn kafka_marker(topic: &str, group: &str, start: i64, end: i64) -> ProgressMarker {
    ProgressMarker::Kafka {
        topic: topic.into(),
        partition: 0,
        start_offset: start,
        end_offset: end,
        consumer_group: group.into(),
        topic_id: None,
    }
}

/// Put a batch for `[start, end]` into the ledger the way the engine moves it:
/// every step of the legal walk up to VERIFIED, then either committed, or sent
/// back for replay as recovery does when a re-check of the stored object
/// fails (FAILED, then REPLAY_REQUIRED).
async fn ledger_batch(
    store: &dyn vtop_state::StateStore,
    id: &str,
    topic: &str,
    group: &str,
    (start, end): (i64, i64),
    committed: bool,
) {
    use vtop_core::state_machine::BatchState;
    let now = chrono::Utc::now().to_rfc3339();
    store
        .save_batch_state(&vtop_state::BatchRecord {
            resume: None,
            batch_id: id.into(),
            tenant: "default".into(),
            source_type: vtop_core::types::SourceType::Kafka,
            source_name: topic.into(),
            format: TelemetryFormat::Raw,
            state: BatchState::Batching,
            progress_start: kafka_marker(topic, group, start, start),
            progress_end: kafka_marker(topic, group, start, end),
            object_uri: None,
            manifest_uri: None,
            object_sha256: None,
            manifest_sha256: None,
            manifest_version_id: None,
            object_size_bytes: None,
            verification_class: None,
            sealed_at: None,
            record_count: Some(end - start + 1),
            error_message: None,
            owner: None,
            lease_expires_at: None,
            created_at: now.clone(),
            updated_at: now,
        })
        .await
        .unwrap();
    for st in [
        BatchState::Sealed,
        BatchState::Compressed,
        BatchState::Checksummed,
        BatchState::ObjectUploaded,
        BatchState::ManifestUploaded,
        BatchState::Verified,
    ] {
        store
            .update_batch_state(id, st, &vtop_state::BatchPatch::default())
            .await
            .unwrap();
    }
    if committed {
        store.mark_source_committed(id).await.unwrap();
    } else {
        store
            .mark_failed(id, "re-check of the stored object failed")
            .await
            .unwrap();
        store
            .update_batch_state(
                id,
                BatchState::ReplayRequired,
                &vtop_state::BatchPatch::default(),
            )
            .await
            .unwrap();
    }
}

/// How long a test waits for a freshly started broker's group coordinator
/// (#665). The first group operation on a new broker creates the offsets
/// topic, and until its partitions have leaders the coordinator answers "not
/// available" or "loading". A bounded wait, not a test assertion: no timeout
/// a test asserts on is lengthened by it.
const COORDINATOR_WARM_UP: std::time::Duration = std::time::Duration::from_secs(30);

/// Whether an error says only that the group coordinator is not ready yet:
/// not available, still loading its offsets, not found by the client yet
/// (`WaitingForCoordinator`, librdkafka's local form of "not available"), or
/// `NotCoordinator` - what a single fresh broker answers while it is still
/// electing itself coordinator for the new offsets topic (the CI job's
/// warm-up step documents it, and these runs saw it on a fresh broker).
/// Matched by name or message because the adapter's commit error carries the
/// broker's error as text. Anything else is a real failure (#665).
fn coordinator_warming_up(error: &str) -> bool {
    [
        "CoordinatorNotAvailable",
        "Coordinator not available",
        "CoordinatorLoadInProgress",
        "Coordinator load in progress",
        "WaitingForCoordinator",
        "Waiting for coordinator",
        "NotCoordinator",
        "Not coordinator",
    ]
    .iter()
    .any(|sign| error.contains(sign))
}

#[test]
fn only_a_coordinator_that_is_not_ready_yet_is_waited_out() {
    for warming in [
        "kafka commit: Consumer commit error: CoordinatorNotAvailable (Broker: Coordinator not available)",
        "kafka commit: Consumer commit error: CoordinatorLoadInProgress (Broker: Coordinator load in progress)",
        "kafka commit: Consumer commit error: WaitingForCoordinator (Local: Waiting for coordinator)",
        "kafka commit: Consumer commit error: NotCoordinator (Broker: Not coordinator)",
    ] {
        assert!(coordinator_warming_up(warming), "{warming}");
    }
    for real in [
        "kafka commit: Consumer commit error: UnknownTopicOrPartition (Broker: Unknown topic or partition)",
        "kafka commit: Consumer commit error: GroupAuthorizationFailed (Broker: Group authorization failed)",
        "kafka commit: Consumer commit error: OffsetMetadataTooLarge (Broker: Offset metadata string too large)",
        "kafka commit: Consumer commit error: RequestTimedOut (Broker: Request timed out)",
        "range of t[0] was read under consumer group g; this engine consumes as h",
    ] {
        assert!(!coordinator_warming_up(real), "{real}");
    }
}

/// What engine A does when it resumes after its claim moved on: commit the
/// offset after ITS batch's range to the group. Returns the group's committed
/// offset as the broker reports it afterwards, which proves Kafka accepted it.
///
/// Against a broker that has just started, the commit can be refused only
/// because the group coordinator is not ready yet (#665): it is retried until
/// [`COORDINATOR_WARM_UP`] runs out. Any other refusal fails at once - it is
/// the premise of #614 that Kafka takes this commit.
async fn stale_commit(topic: &str, group: &str, end: i64) -> i64 {
    let mut a = KafkaSource::new(kafka_cfg(&bootstrap(), group), TelemetryFormat::Raw).unwrap();
    let marker = kafka_marker(topic, group, 0, end);
    through_warm_up!(
        "Kafka refused the stale commit; the premise of #614 no longer holds",
        a.commit_progress(&marker).await
    );
    // Read it back: a commit that was dropped, or landed elsewhere, must not
    // pass as planted.
    let at = group_offset(topic, group);
    assert_eq!(
        at,
        end + 1,
        "the stale commit was accepted, but the group's committed offset is {at}, not the \
         {} it planted",
        end + 1
    );
    at
}

/// The group's committed offset for partition 0 of `topic`, from the broker.
/// Waits out a coordinator that is not ready yet, as [`stale_commit`] does
/// (#665); any other error fails at once.
fn group_offset(topic: &str, group: &str) -> i64 {
    use rdkafka::consumer::{BaseConsumer, Consumer};
    use rdkafka::topic_partition_list::TopicPartitionList;

    let probe: BaseConsumer = build_client_config(&kafka_cfg(&bootstrap(), group))
        .unwrap()
        .create()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition(topic, 0);
    let deadline = std::time::Instant::now() + COORDINATOR_WARM_UP;
    let committed = loop {
        match probe.committed_offsets(tpl.clone(), std::time::Duration::from_secs(10)) {
            Ok(committed) => break committed,
            Err(e)
                if coordinator_warming_up(&format!("{e:?} {e}"))
                    && std::time::Instant::now() < deadline =>
            {
                eprintln!(
                    "reading the group's committed offset: coordinator not ready ({e}); retrying"
                );
                std::thread::sleep(std::time::Duration::from_millis(250));
            }
            Err(e) => panic!("read the group's committed offset: {e}"),
        }
    };
    match committed.find_partition(topic, 0).map(|e| e.offset()) {
        Some(rdkafka::Offset::Offset(at)) => at,
        other => panic!("the group has no committed offset: {other:?}"),
    }
}

/// An engine B on `db` reading only `topic` as `group`: recover (the restart),
/// then run passes until it has committed a batch the ledger did not hold, and
/// return the start offsets of the batches it committed, lowest first.
async fn restart_and_read(db: &str, work: &std::path::Path, topic: &str, group: &str) -> Vec<i64> {
    let mut engine = engine_on(db, work, topic, group).await;
    engine.recover().await.expect("recovery");
    read_until_a_new_commit(&mut engine).await
}

/// An engine on `db` that reads only `topic`, as `group`, into the mock store.
async fn engine_on(db: &str, work: &std::path::Path, topic: &str, group: &str) -> vtop_cli::Engine {
    let mut cfg = vtop_cli::testkit::file_config(work.to_str().unwrap(), db, vec![], "mock");
    cfg.sources.file = None;
    let mut kafka = kafka_cfg(&bootstrap(), group);
    kafka.topic_include_regex = format!("^{topic}$");
    cfg.sources.kafka = Some(kafka);
    cfg.batching.source_poll_wait_ms = 2_000;
    vtop_cli::Engine::new(cfg, vtop_core::config::StreamsConfig { streams: vec![] })
        .await
        .expect("engine B starts")
}

/// Run passes until `engine` commits a batch the ledger did not hold before;
/// the start offsets of the new committed batches, lowest first.
async fn read_until_a_new_commit(engine: &mut vtop_cli::Engine) -> Vec<i64> {
    use vtop_core::state_machine::BatchState;
    let ledger_ids: std::collections::HashSet<String> = engine
        .store
        .list_batches()
        .await
        .unwrap()
        .into_iter()
        .map(|b| b.batch_id)
        .collect();
    for _ in 0..15 {
        through_warm_up!(
            "a read pass",
            engine
                .process_once(vtop_core::types::SourceType::Kafka)
                .await
        );
        let mut starts: Vec<i64> = engine
            .store
            .list_batches()
            .await
            .unwrap()
            .into_iter()
            .filter(|b| b.state == BatchState::SourceCommitted && !ledger_ids.contains(&b.batch_id))
            .map(|b| match b.progress_start {
                ProgressMarker::Kafka { start_offset, .. } => start_offset,
                other => panic!("a Kafka batch carries a Kafka marker: {other:?}"),
            })
            .collect();
        if !starts.is_empty() {
            starts.sort_unstable();
            return starts;
        }
    }
    panic!("engine B committed nothing in 15 passes over a topic with unread records");
}

/// #614, the confirmed consequence. Engine B has archived and committed
/// `[0, 19]`; engine A, which lost its claim on the batch `[0, 4]`, then
/// commits offset 5. Kafka accepts it - the group's offset goes BACKWARDS - but
/// a restarted engine reads on from the ledger's 20, not from the group's 5,
/// and moves the group's offset back up to 20 so lag monitoring agrees.
///
/// Against the code before #614 this fails: the restart resumed from the
/// group's offset and archived `[5, 19]` again.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_stale_commit_behind_the_ledger_does_not_move_where_a_restart_reads() {
    let (topic, _cleanup) = fresh_topic("stale_back", 40).await;
    let group = unique_group("stale-back");
    let dir = tempfile::tempdir().unwrap();
    let db = format!("sqlite://{}", dir.path().join("state.db").display());
    {
        let store = vtop_state::SqliteStateStore::connect(&db).await.unwrap();
        ledger_batch(&store, "b-0-19", &topic, &group, (0, 19), true).await;
    }
    assert_eq!(
        stale_commit(&topic, &group, 4).await,
        5,
        "precondition: Kafka took the stale commit and moved the group's offset back"
    );

    let mut engine = engine_on(&db, &dir.path().join("work"), &topic, &group).await;
    engine.recover().await.expect("recovery");
    assert_eq!(
        group_offset(&topic, &group),
        20,
        "the restart left the group's offset behind the ledger, so lag monitoring reports \
         archived records as unread"
    );
    let starts = read_until_a_new_commit(&mut engine).await;
    assert_eq!(
        starts[0], 20,
        "the restart read from offset {} - the stale group offset decided, not the ledger, \
         and records the ledger holds as archived were archived again (committed starts: \
         {starts:?})",
        starts[0]
    );
}

/// #614, the open question: can a stale commit move the offset FORWARD past a
/// range that is not intact? On Kafka's side, yes. Engine B committed `[0, 9]`,
/// re-checked engine A's verified batch `[10, 19]`, found its object damaged
/// and sent it back for replay (REPLAY_REQUIRED). A then resumes and commits
/// offset 20 for that batch, and Kafka accepts it. Before #614 the restart's
/// rewind to 10 was clamped to the group's 20 and `[10, 19]` was never
/// archived. With the ledger deciding, the range is re-read.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_stale_commit_past_a_range_sent_back_for_replay_does_not_skip_it() {
    let (topic, _cleanup) = fresh_topic("stale_fwd", 40).await;
    let group = unique_group("stale-fwd");
    let dir = tempfile::tempdir().unwrap();
    let db = format!("sqlite://{}", dir.path().join("state.db").display());
    {
        let store = vtop_state::SqliteStateStore::connect(&db).await.unwrap();
        ledger_batch(&store, "b-0-9", &topic, &group, (0, 9), true).await;
        ledger_batch(&store, "b-10-19", &topic, &group, (10, 19), false).await;
    }
    assert_eq!(
        stale_commit(&topic, &group, 19).await,
        20,
        "precondition: Kafka took the stale commit and moved the group's offset past [10, 19]"
    );

    let starts = restart_and_read(&db, &dir.path().join("work"), &topic, &group).await;
    assert_eq!(
        starts[0], 10,
        "the restart read from offset {} - a range sent back for replay was skipped because \
         a stale commit moved the group's offset past it (committed starts: {starts:?})",
        starts[0]
    );
}

/// #614 with ONE engine, no stale engine involved. Batch `[0, 9]` reached
/// VERIFIED but its Kafka commit failed, so it stayed VERIFIED; the next batch
/// `[10, 19]` committed (the group's offset went to 20). On restart recovery
/// re-checks `[0, 9]` against storage and commits it. Before #614 that commit
/// was sent to Kafka and moved the group's offset BACK to 10, and the restart
/// read `[10, 19]` again. Now the range is recorded SOURCE_COMMITTED as
/// superseded, the group's offset stays at 20, and reading resumes at 20.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn recovering_an_older_verified_batch_does_not_move_the_group_offset_back() {
    use vtop_core::manifest::ManifestBuilder;
    use vtop_core::state_machine::BatchState;
    use vtop_core::types::{CompressionType, SourceType};
    use vtop_state::StateStore;

    let (topic, _cleanup) = fresh_topic("superseded", 40).await;
    let group = unique_group("superseded");
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    let db = format!("sqlite://{}", dir.path().join("state.db").display());

    // The VERIFIED batch [0, 9]: an object and a manifest the re-check will
    // find intact.
    let marker = kafka_marker(&topic, &group, 0, 9);
    let object_uri = "s3://telemetry-data/x/b-0-9.raw.gz";
    let manifest_uri = "s3://telemetry-data/x/b-0-9.manifest.json";
    let object_bytes = b"archived-bytes";
    let object_digest = vtop_core::checksum::sha256_bytes(object_bytes);
    let manifest = ManifestBuilder {
        batch_id: "b-0-9".into(),
        tenant: "default".into(),
        source_type: SourceType::Kafka,
        source_name: topic.clone(),
        format: TelemetryFormat::Raw,
        compression: CompressionType::None,
        record_count: 10,
        first_timestamp: None,
        last_timestamp: None,
        source_progress: marker.clone(),
        object_uri: object_uri.into(),
        object_size: object_bytes.len() as u64,
        object_checksum_algorithm: "sha256".into(),
        object_checksum: object_digest.clone(),
        manifest_uri: manifest_uri.into(),
        path_template: "test".into(),
        resolved_prefix: "x".into(),
        upload_backend: "mock".into(),
        created_at: chrono::Utc::now().to_rfc3339(),
    }
    .build()
    .unwrap();
    let manifest_path = manifest.write_to_file(&work).unwrap();
    {
        let store = vtop_state::SqliteStateStore::connect(&db).await.unwrap();
        let now = chrono::Utc::now().to_rfc3339();
        store
            .save_batch_state(&vtop_state::BatchRecord {
                resume: None,
                batch_id: "b-0-9".into(),
                tenant: "default".into(),
                source_type: SourceType::Kafka,
                source_name: topic.clone(),
                format: TelemetryFormat::Raw,
                state: BatchState::Batching,
                progress_start: kafka_marker(&topic, &group, 0, 0),
                progress_end: marker,
                object_uri: Some(object_uri.into()),
                manifest_uri: Some(manifest_uri.into()),
                object_sha256: Some(object_digest.clone()),
                manifest_sha256: Some(manifest.manifest.sha256.clone()),
                manifest_version_id: None,
                object_size_bytes: Some(object_bytes.len() as i64),
                verification_class: None,
                sealed_at: None,
                record_count: Some(10),
                error_message: None,
                owner: None,
                lease_expires_at: None,
                created_at: now.clone(),
                updated_at: now,
            })
            .await
            .unwrap();
        for st in [
            BatchState::Sealed,
            BatchState::Compressed,
            BatchState::Checksummed,
            BatchState::ObjectUploaded,
            BatchState::ManifestUploaded,
            BatchState::Verified,
        ] {
            store
                .update_batch_state("b-0-9", st, &vtop_state::BatchPatch::default())
                .await
                .unwrap();
        }
        // The next batch, read after it and committed - Kafka's offset with it.
        ledger_batch(&store, "b-10-19", &topic, &group, (10, 19), true).await;
    }
    assert_eq!(
        stale_commit(&topic, &group, 19).await,
        20,
        "precondition: the later batch's commit put the group at 20"
    );

    let mut engine = engine_on(&db, &work, &topic, &group).await;
    let staged = dir.path().join("staged-object");
    std::fs::write(&staged, object_bytes).unwrap();
    engine
        .backend
        .put_object(
            &staged,
            object_uri,
            Some(vtop_upload::ObjectChecksum::new("sha256", &object_digest)),
        )
        .await
        .unwrap();
    engine
        .backend
        .put_manifest(
            &manifest_path,
            manifest_uri,
            Some(vtop_upload::ObjectChecksum::new(
                "sha256",
                &manifest.manifest.sha256,
            )),
        )
        .await
        .unwrap();
    let summary = engine.recover().await.expect("recovery");
    assert_eq!(
        summary.committed, 1,
        "the VERIFIED batch is committed: {summary:?}"
    );
    assert_eq!(
        engine
            .store
            .get_batch("b-0-9")
            .await
            .unwrap()
            .unwrap()
            .state,
        BatchState::SourceCommitted
    );
    assert_eq!(
        group_offset(&topic, &group),
        20,
        "recovery's commit of the older range moved the group's offset backwards"
    );
    let starts = read_until_a_new_commit(&mut engine).await;
    assert_eq!(
        starts[0], 20,
        "the restart read from offset {} - recovering an older batch moved where this \
         engine resumes, and archived records were read again (committed starts: {starts:?})",
        starts[0]
    );
}

// ---------------------------------------------------------------------------
// #623: a partition that stops being read until the engine restarts.
// ---------------------------------------------------------------------------

/// Append `n` records to `topic` and wait until the broker has them.
fn produce(topic: &str, n: usize) {
    use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
    let producer: BaseProducer = build_client_config(&kafka_cfg(&bootstrap(), "vtop-it-producer"))
        .unwrap()
        .create()
        .expect("producer");
    for i in 0..n {
        let payload = format!("CEF:0|VTOP|IT|1.0|{i}|Stall|3|src=10.0.0.{}", i % 250);
        // A large backlog fills the local queue: let it drain and retry.
        while let Err((e, _)) = producer.send(BaseRecord::<(), str>::to(topic).payload(&payload)) {
            assert!(
                matches!(
                    e,
                    rdkafka::error::KafkaError::MessageProduction(
                        rdkafka::types::RDKafkaErrorCode::QueueFull
                    )
                ),
                "enqueue produce: {e}"
            );
            producer.poll(std::time::Duration::from_millis(10));
        }
    }
    producer
        .flush(std::time::Duration::from_secs(10))
        .expect("flush produce");
}

fn kafka_source(name: &str) -> DiscoveredSource {
    DiscoveredSource {
        source_type: vtop_core::types::SourceType::Kafka,
        source_name: name.to_string(),
        format: TelemetryFormat::Cef,
    }
}

/// Route the adapter's warnings into the test's captured output (#675). The
/// stall check, its re-assign fallback and the rebuild report only through
/// `tracing`, and without a subscriber a live failure showed none of them, so
/// which path it took could not be read from the CI log.
fn capture_adapter_warnings() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let _ = tracing_subscriber::fmt()
            .with_test_writer()
            .with_ansi(false)
            .with_env_filter(tracing_subscriber::EnvFilter::new("vtop_adapters=info"))
            .try_init();
    });
}

/// One pass at the engine's default 250ms window; records read per source.
/// A failed pass reads nothing, as in the engine, which retries next cycle: a
/// broker whose group coordinator is still being created fails the first
/// pass that asks it for a committed offset.
async fn read_pass(adapter: &mut KafkaSource, sources: &[DiscoveredSource]) -> Vec<usize> {
    capture_adapter_warnings();
    let report = match adapter
        .read_all_batch_candidates(
            sources,
            1000,
            1 << 20,
            std::time::Duration::from_millis(250),
        )
        .await
    {
        Ok(report) => report,
        Err(e) => {
            eprintln!("read pass failed (the engine retries it): {e}");
            return vec![0; sources.len()];
        }
    };
    report
        .outcomes
        .iter()
        .map(|outcome| {
            outcome
                .result
                .as_ref()
                .expect("per-source result ok")
                .iter()
                .map(|r| r.records.len())
                .sum()
        })
        .collect()
}

/// A topic of `partitions` partitions, each with `records` records of 10 KiB.
async fn wide_topic(tag: &str, partitions: i32, records: usize) -> (String, TopicCleanup) {
    use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
    use rdkafka::producer::{BaseProducer, BaseRecord, Producer};

    let topic = fresh_topic_name(tag);
    let cfg = build_client_config(&kafka_cfg(&bootstrap(), "vtop-it-admin")).unwrap();
    let admin: AdminClient<_> = cfg.create().unwrap();
    admin
        .create_topics(
            &[NewTopic::new(
                &topic,
                partitions,
                TopicReplication::Fixed(1),
            )],
            &AdminOptions::new(),
        )
        .await
        .expect("create_topics call failed")
        .pop()
        .expect("one topic result")
        .expect("topic creation failed");
    let cleanup = TopicCleanup(topic.clone());
    let producer: BaseProducer = cfg.create().unwrap();
    let payload = "x".repeat(10 << 10);
    for partition in 0..partitions {
        for _ in 0..records {
            let record = BaseRecord::<(), str>::to(&topic)
                .partition(partition)
                .payload(&payload);
            producer.send(record).expect("enqueue produce");
        }
        producer
            .flush(std::time::Duration::from_secs(30))
            .expect("flush produce");
    }
    (topic, cleanup)
}

/// Passes over `sources`, and what each partition is to give next.
struct Passes {
    adapter: KafkaSource,
    sources: Vec<DiscoveredSource>,
    /// What a topic may give in one pass, in records and in bytes.
    budget: (usize, usize),
    next: HashMap<(usize, i32), i64>,
}

impl Passes {
    fn over(topics: &[&str], budget: (usize, usize)) -> Self {
        let mut cfg = kafka_cfg(&bootstrap(), &unique_group("turns"));
        cfg.topic_include_regex = format!("^({})$", topics.join("|"));
        Self {
            adapter: KafkaSource::new(cfg, TelemetryFormat::Raw).unwrap(),
            sources: topics.iter().copied().map(kafka_source).collect(),
            budget,
            next: HashMap::new(),
        }
    }

    /// One pass, and how many records it read of each topic. Every record comes
    /// once and in order, whatever an earlier pass left in the client's queue.
    async fn one(&mut self, another_follows: bool) -> Vec<usize> {
        let report = through_warm_up!("a pass", {
            if another_follows {
                self.adapter.another_pass_follows();
            }
            self.adapter
                .read_all_batch_candidates(
                    &self.sources,
                    self.budget.0,
                    self.budget.1,
                    std::time::Duration::from_secs(3),
                )
                .await
        });
        let mut read = vec![0; self.sources.len()];
        for outcome in report.outcomes {
            for one in outcome.result.expect("every topic can be read") {
                let ProgressMarker::Kafka {
                    partition,
                    start_offset,
                    end_offset,
                    ..
                } = &one.progress_end
                else {
                    panic!("not a kafka marker")
                };
                let of = (outcome.source_index, *partition);
                let next = self.next.entry(of).or_default();
                assert_eq!(*start_offset, *next, "topic and partition {of:?}");
                *next = end_offset + 1;
                assert_eq!(one.records.len() as i64, *next - start_offset);
                read[outcome.source_index] += one.records.len();
            }
        }
        read
    }
}

/// One topic, more behind in each partition than one fetch brings. A pass that
/// another one follows ends at the topic's budget and pauses nothing, so the
/// partitions take turns. The pause dropped what was fetched and put all of
/// them back in the client's order: the first partition was read to its end,
/// then the second. A topic that is written to all the time has no such end, and
/// its last partitions were not read at all.
///
/// The topic is alone: with another one the client's list of partitions is never
/// empty, and it goes on where it was after a pause. One answer of the broker
/// holds records of all 12 partitions. This says nothing of a topic with more
/// partitions than one answer holds.
///
/// The passes end by bytes, with the 98th record of 10 KiB: it was handed out and
/// does not fit. Its partition is not paused, so only the seek at the start of
/// the next pass brings it back.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn the_partitions_of_one_busy_topic_take_turns() {
    const PARTITIONS: i32 = 12;
    const RECORDS: usize = 400;
    let (busy, _busy) = wide_topic("turns", PARTITIONS, RECORDS).await;
    let mut passes = Passes::over(&[&busy], (10_000, 1_000_000));
    let all = PARTITIONS as usize * RECORDS;
    let (mut read, mut count, mut all_had_a_turn_at) = (0, 0, None);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(180);
    while read < all {
        assert!(std::time::Instant::now() < deadline, "{read} of {all}");
        let of_the_pass = passes.one(true).await[0];
        assert!(of_the_pass <= 97, "{of_the_pass} records");
        read += of_the_pass;
        count += 1;
        let had_a_turn = passes.next.len();
        if had_a_turn == PARTITIONS as usize {
            all_had_a_turn_at.get_or_insert(read);
        }
        assert!(
            read < all / 2 || all_had_a_turn_at.is_some(),
            "{had_a_turn} of {PARTITIONS} partitions had a turn in {read} of {all} records"
        );
    }
    println!("{count} passes; every partition had a turn after {all_had_a_turn_at:?} records");
    assert_eq!(passes.adapter.assignments(), 1);
}

/// A pass that no other follows, as in `process-once`, gives each topic its
/// whole budget, also between passes that end at the first full one.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn the_only_pass_gives_each_topic_its_whole_budget() {
    const RECORDS: usize = 600;
    const BUDGET: usize = 100;
    let (one, _one) = wide_topic("only-a", 2, RECORDS / 2).await;
    let (two, _two) = wide_topic("only-b", 1, RECORDS).await;
    let mut passes = Passes::over(&[&one, &two], (BUDGET, 100 << 20));
    let mut read = [0, 0];
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(180);
    for pass in 0.. {
        if read == [RECORDS; 2] {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "{read:?}");
        let of = passes.one(pass != 1).await;
        assert!(of.iter().all(|&n| n <= BUDGET), "{of:?}");
        assert!(
            pass != 1 || of == [BUDGET; 2],
            "{of:?} records in the only pass"
        );
        read = [read[0] + of[0], read[1] + of[1]];
    }
    assert_eq!(passes.adapter.assignments(), 1);
}

/// #623, reproduced: ONE pass that reads nothing, while a partition assigned
/// at `Offset::Stored` has not delivered yet, stopped the consumer for good.
///
/// That pass made the old retry re-assign every partition. The re-assign
/// restarts every fetcher, and the fetch it starts cannot go out until the
/// broker answers the long poll already in flight (`fetch.wait.max.ms`,
/// 500ms), so a 250ms pass read nothing again, and re-assigned again, on every
/// pass after it. Records kept arriving and none was read until a restart.
/// The partition at `Stored` here is an empty topic, which is the common case:
/// it never delivers, so it is "pending" for the life of the process.
///
/// Before the fix every pass after the quiet one read 0 of the 5 records
/// produced before it; a fresh adapter (a restart) read them all.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_pass_that_reads_nothing_does_not_stop_the_consumer_reading() {
    let (busy, _busy_cleanup) = fresh_topic("stall_busy", 20).await;
    let (quiet, _quiet_cleanup) = fresh_topic("stall_quiet", 0).await;
    let group = unique_group("stall-quiet-pass");
    let mut adapter =
        KafkaSource::new(kafka_cfg(&bootstrap(), &group), TelemetryFormat::Cef).unwrap();
    // A concrete position for the busy topic, as recovery or the ledger's
    // seed gives one; the empty topic resolves at Offset::Stored.
    through_warm_up!(
        "rewind",
        adapter
            .replay_from_marker(&kafka_marker(&busy, &group, 0, 0))
            .await
    );
    let sources = vec![kafka_source(&busy), kafka_source(&quiet)];

    let mut warm = 0;
    for _ in 0..3 {
        produce(&busy, 5);
        warm += read_pass(&mut adapter, &sources).await[0];
    }
    assert!(warm > 0, "precondition: the busy topic is read");

    // The quiet pass: nothing new, nothing read.
    read_pass(&mut adapter, &sources).await;

    let mut after = Vec::new();
    for _ in 0..8 {
        produce(&busy, 5);
        after.push(read_pass(&mut adapter, &sources).await[0]);
    }
    assert!(
        after.iter().sum::<usize>() >= 30,
        "the consumer stopped reading after one quiet pass: records read per pass since \
         {after:?}, of 5 produced before each"
    );
}

/// #623, hypothesis 1: one partition stops being read while the others carry
/// traffic. Sticky assignment never restarts a fetcher on its own, and the
/// old retry fired only after a pass that read nothing, which never comes
/// while another partition delivers - so the partition stayed unread until a
/// restart. The stall check re-assigns it, whatever the others do.
///
/// A fetcher that dies is stood in for by pausing the partition on the
/// consumer behind the adapter's back (the test seam). Before the fix the
/// victim read nothing for the whole 45s while the busy topic was read on
/// every pass.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_partition_that_stops_while_others_deliver_is_reassigned() {
    let (busy, _busy_cleanup) = fresh_topic("stall_others", 10).await;
    let (victim, _victim_cleanup) = fresh_topic("stall_victim", 10).await;
    let group = unique_group("stall-one-partition");
    let mut adapter =
        KafkaSource::new(kafka_cfg(&bootstrap(), &group), TelemetryFormat::Cef).unwrap();
    let sources = vec![kafka_source(&busy), kafka_source(&victim)];

    // Drain all 10 seeded records of each topic first, so every record the
    // victim delivers after the stall is one produced after it (review of
    // #644: a seeded record still queued would satisfy the count for the
    // wrong reason).
    let mut read = vec![0usize; 2];
    let warmup = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while read.iter().any(|&n| n < 10) {
        assert!(
            std::time::Instant::now() < warmup,
            "precondition: both topics are drained, got {read:?}"
        );
        for (i, n) in read_pass(&mut adapter, &sources)
            .await
            .into_iter()
            .enumerate()
        {
            read[i] += n;
        }
    }

    adapter
        .stop_fetcher_behind_the_adapter(&victim, 0)
        .expect("stop the victim's fetcher");
    produce(&victim, 10);

    let started = std::time::Instant::now();
    let deadline = started + std::time::Duration::from_secs(45);
    let mut busy_during = 0;
    let mut victim_after = 0;
    while victim_after < 10 && std::time::Instant::now() < deadline {
        produce(&busy, 2);
        let pass = read_pass(&mut adapter, &sources).await;
        busy_during += pass[0];
        victim_after += pass[1];
    }
    assert!(busy_during > 0, "the other topic kept delivering");
    assert_eq!(
        victim_after,
        10,
        "the stalled partition was not read again within {:?} while the other topic \
         delivered {busy_during} records",
        started.elapsed()
    );
}

/// Review of #644: with `auto.offset.reset=latest` and nothing committed, a
/// partition that stalls before its first delivery is assigned at
/// `Offset::Stored`, which resolves to the END of the log. Recovering it
/// with another `Stored` assign would start at the new end and skip every
/// record that piled up while it was stalled. The recovery assigns it at an
/// explicit offset instead, so all of them are read.
///
/// The victim's fetcher is stopped before it delivers anything. Ten records
/// arrive before the first stall check and five after it; all fifteen must
/// be read.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_partition_started_at_the_end_of_the_log_recovers_without_skipping() {
    let (busy, _busy_cleanup) = fresh_topic("stall_latest_busy", 0).await;
    let (victim, _victim_cleanup) = fresh_topic("stall_latest_victim", 0).await;
    let group = unique_group("stall-latest");
    let mut cfg = kafka_cfg(&bootstrap(), &group);
    cfg.auto_offset_reset = "latest".into();
    let mut adapter = KafkaSource::new(cfg, TelemetryFormat::Cef).unwrap();
    let sources = vec![kafka_source(&busy), kafka_source(&victim)];

    // Both partitions resolve to the end of the (empty) log; the busy one
    // then delivers on every pass.
    let mut busy_read = 0;
    let warmup = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while busy_read == 0 {
        assert!(
            std::time::Instant::now() < warmup,
            "precondition: the busy topic is read"
        );
        produce(&busy, 2);
        busy_read += read_pass(&mut adapter, &sources).await[0];
    }
    adapter
        .stop_fetcher_behind_the_adapter(&victim, 0)
        .expect("stop the victim's fetcher");
    produce(&victim, 10);

    let started = std::time::Instant::now();
    let deadline = started + std::time::Duration::from_secs(50);
    let mut victim_read = 0;
    let mut busy_during = 0;
    let mut victim_reads_at: Vec<(u128, usize)> = Vec::new();
    let mut produced_late = false;
    while victim_read < 15 && std::time::Instant::now() < deadline {
        // Five more after the first stall check could have run.
        if !produced_late && started.elapsed() > std::time::Duration::from_secs(14) {
            produce(&victim, 5);
            produced_late = true;
        }
        produce(&busy, 2);
        let pass = read_pass(&mut adapter, &sources).await;
        busy_during += pass[0];
        victim_read += pass[1];
        if pass[1] > 0 {
            victim_reads_at.push((started.elapsed().as_millis(), pass[1]));
        }
    }
    // Only the victim stalled: a regression that stopped both partitions
    // must not pass as a recovery (review of #644).
    assert!(
        busy_during > 0,
        "the busy topic stopped delivering after the victim was paused"
    );
    assert_eq!(
        victim_read,
        15,
        "records produced while the partition was stalled were skipped or never read \
         (within {:?}; stall recoveries: {}; victim reads (ms, records): {victim_reads_at:?})",
        started.elapsed(),
        adapter.stall_recoveries()
    );
}

/// Review of #644: a HEALTHY partition that started at the end of the log
/// (`latest`, nothing committed) and has had nothing new since is idle, not
/// stalled - even when records were written shortly before the assign. The
/// stall check must not mistake those for records the fetcher failed to
/// deliver and rewind onto them: `latest` skips them on purpose.
///
/// Before the fix the start was looked up from 60s before the assign, found
/// the seeded record, and the partition was rewound and read it.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn an_idle_partition_started_at_the_end_is_not_rewound_onto_older_records() {
    let (busy, _busy_cleanup) = fresh_topic("stall_latest_idle_busy", 0).await;
    // Written moments before the assign; latest must skip it.
    let (idle, _idle_cleanup) = fresh_topic("stall_latest_idle", 1).await;
    let group = unique_group("stall-latest-idle");
    let mut cfg = kafka_cfg(&bootstrap(), &group);
    cfg.auto_offset_reset = "latest".into();
    let mut adapter = KafkaSource::new(cfg, TelemetryFormat::Cef).unwrap();
    let sources = vec![kafka_source(&busy), kafka_source(&idle)];

    // Long enough for the idle partition to become due and be checked
    // (STALL_AFTER plus a check interval), with the busy topic delivering.
    let started = std::time::Instant::now();
    let mut busy_read = 0;
    let mut idle_read = 0;
    while started.elapsed() < std::time::Duration::from_secs(25) {
        produce(&busy, 2);
        let pass = read_pass(&mut adapter, &sources).await;
        busy_read += pass[0];
        idle_read += pass[1];
    }
    assert!(busy_read > 0, "precondition: the busy topic is read");
    assert_eq!(
        idle_read, 0,
        "a healthy idle partition was rewound onto a record from before its assign"
    );
}

/// #623, as a run of the research benchmark hit it on v0.7.0: ONE
/// partition with a large backlog, a fresh group, 4 MiB passes. The first
/// batch (two passes) was committed, and from the next pass on every pass
/// read nothing for over ten minutes, with no error, no seek and no rewind,
/// while the broker held 578,093 unread records. A restart read them.
///
/// Once the partition has delivered, it is assigned at a
/// concrete offset, and nothing in v0.7.0 ever re-assigns such a partition:
/// the only retry was for a partition still waiting on `Offset::Stored`.
/// Why its fetcher stopped is not in that log; stopping it behind the
/// adapter's back stands in for it here. Before the fix this read nothing
/// for the whole 45s.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_single_partition_that_stops_right_after_its_first_commit_is_read_again() {
    let (topic, _cleanup) = fresh_topic("stall_backlog", 0).await;
    produce(&topic, 600_000);
    let group = unique_group("stall-backlog");
    let mut adapter =
        KafkaSource::new(kafka_cfg(&bootstrap(), &group), TelemetryFormat::Cef).unwrap();
    let sources = vec![kafka_source(&topic)];
    // A budget the passes never fill, so no pass rejects a record and forces
    // a fresh assign: the partition stays assigned, as it did in that run.
    let budget = 256 << 20;

    // Read until the partition has delivered, so it is held at a concrete
    // offset as in that run, then commit what was read. How many passes that
    // takes, or how much of the backlog they drain, does not matter (review
    // of #644): records are produced after the stop, so some always wait.
    let mut last_end = -1;
    let warmup = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while last_end < 0 {
        assert!(
            std::time::Instant::now() < warmup,
            "precondition: the backlog is read"
        );
        let report = adapter
            .read_all_batch_candidates(
                &sources,
                1_000_000,
                budget,
                std::time::Duration::from_millis(250),
            )
            .await;
        let Ok(report) = report else { continue };
        let reads = report.outcomes[0].result.as_ref().expect("source ok");
        for read in reads {
            if let ProgressMarker::Kafka { end_offset, .. } = &read.progress_end {
                last_end = last_end.max(*end_offset);
            }
        }
    }
    through_warm_up!(
        "commit the first batch",
        adapter
            .commit_progress(&kafka_marker(&topic, &group, 0, last_end))
            .await
    );
    adapter
        .stop_fetcher_behind_the_adapter(&topic, 0)
        .expect("stop the fetcher");
    // However much of the backlog the first passes took, records wait.
    produce(&topic, 1_000);

    let started = std::time::Instant::now();
    let mut after = 0;
    while after == 0 && started.elapsed() < std::time::Duration::from_secs(45) {
        after += read_pass(&mut adapter, &sources).await[0];
    }
    assert!(
        after > 0,
        "the partition was not read again within {:?} after its first commit, with \
         {} records waiting",
        started.elapsed(),
        601_000 - (last_end + 1)
    );
}

/// Review of #644: recovering ONE stalled partition must not move another
/// partition that started at the end of the log (`latest`, nothing
/// committed) and has not delivered yet. A whole re-assign resolved that
/// partition at the end of the log again, so records written to it just
/// before the recovery were skipped.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn recovering_one_partition_does_not_move_another_that_started_at_the_end() {
    let (busy, _busy_cleanup) = fresh_topic("stall_iso_busy", 0).await;
    let (victim, _victim_cleanup) = fresh_topic("stall_iso_victim", 0).await;
    let (quiet, _quiet_cleanup) = fresh_topic("stall_iso_quiet", 0).await;
    let group = unique_group("stall-isolated");
    let mut cfg = kafka_cfg(&bootstrap(), &group);
    cfg.auto_offset_reset = "latest".into();
    let mut adapter = KafkaSource::new(cfg, TelemetryFormat::Cef).unwrap();
    let sources = vec![
        kafka_source(&busy),
        kafka_source(&victim),
        kafka_source(&quiet),
    ];

    let mut busy_read = 0;
    let warmup = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while busy_read == 0 {
        assert!(
            std::time::Instant::now() < warmup,
            "precondition: the busy topic is read"
        );
        produce(&busy, 2);
        busy_read += read_pass(&mut adapter, &sources).await[0];
    }
    adapter
        .stop_fetcher_behind_the_adapter(&victim, 0)
        .expect("stop the victim's fetcher");
    produce(&victim, 10);

    // Until the stall check decides to recover the victim.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(45);
    let mut victim_read = 0;
    let mut quiet_read = 0;
    while adapter.stall_recoveries() == 0 {
        assert!(
            std::time::Instant::now() < deadline,
            "precondition: the stall check recovers the victim"
        );
        produce(&busy, 2);
        let pass = read_pass(&mut adapter, &sources).await;
        victim_read += pass[1];
        quiet_read += pass[2];
    }
    assert_eq!(
        quiet_read, 0,
        "precondition: nothing was written to quiet yet"
    );
    // Written in the gap between the decision and the recovery itself.
    produce(&quiet, 3);

    let settle = std::time::Instant::now() + std::time::Duration::from_secs(30);
    while (victim_read < 10 || quiet_read < 3) && std::time::Instant::now() < settle {
        produce(&busy, 2);
        let pass = read_pass(&mut adapter, &sources).await;
        victim_read += pass[1];
        quiet_read += pass[2];
    }
    assert_eq!(
        victim_read,
        10,
        "the stalled partition was recovered (stall recoveries: {})",
        adapter.stall_recoveries()
    );
    assert_eq!(
        quiet_read,
        3,
        "recovering another partition skipped records written to one that started at \
         the end of the log, or it was never read (within 30s of the recovery; stall \
         recoveries: {})",
        adapter.stall_recoveries()
    );
}

/// #675: the first metadata answer for a topic can list no partitions - the
/// broker has not applied a topic created moments before. The adapter cached
/// that answer for five minutes, so the topic was in no assignment and none of
/// its records were read; the stall check, which watches assigned partitions,
/// never saw it. That gives the signature of the CI failure of the
/// stall-isolation test above: its quiet topic, created last, read 0 of 3 for
/// the whole 30s while the victim recovered. Here the first pass asks before
/// the topic exists, which gets that answer every time.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_topic_the_broker_did_not_list_at_the_first_pass_is_read_once_it_does() {
    let late = fresh_topic_name("late");
    let group = unique_group("late-topic");
    // `latest`: the adapter was reading the topic before it existed, so every
    // record in it is newer than the start `latest` promises, and none may be
    // skipped (#675 follow-up).
    let mut cfg = kafka_cfg(&bootstrap(), &group);
    cfg.auto_offset_reset = "latest".into();
    let mut adapter = KafkaSource::new(cfg, TelemetryFormat::Cef).unwrap();
    let sources = vec![kafka_source(&late)];

    // The pass asks the broker for the topic's partitions, gets none, and
    // reads nothing: with nothing to assign it returns before any poll, so
    // the group coordinator cannot fail it.
    let first = adapter
        .read_all_batch_candidates(
            &sources,
            1000,
            1 << 20,
            std::time::Duration::from_millis(250),
        )
        .await
        .expect("precondition: a pass over a topic the broker does not list succeeds");
    assert!(
        first.outcomes[0].result.as_ref().is_ok_and(Vec::is_empty),
        "precondition: nothing is read from a topic that does not exist yet"
    );
    let _late_cleanup = create_topic(&late).await;
    produce(&late, 3);

    let started = std::time::Instant::now();
    let mut late_read = 0;
    while late_read < 3 && started.elapsed() < std::time::Duration::from_secs(30) {
        late_read += read_pass(&mut adapter, &sources).await[0];
    }
    assert_eq!(
        late_read,
        3,
        "a topic the broker did not list at the first pass was not read within {:?}",
        started.elapsed()
    );
}

/// Records read per (source index, partition) in one 250ms pass; a failed
/// pass reads nothing, as in `read_pass`.
async fn read_pass_by_partition(
    adapter: &mut KafkaSource,
    sources: &[DiscoveredSource],
) -> HashMap<(usize, i32), usize> {
    capture_adapter_warnings();
    let mut counts = HashMap::new();
    let Ok(report) = adapter
        .read_all_batch_candidates(
            sources,
            1000,
            1 << 20,
            std::time::Duration::from_millis(250),
        )
        .await
    else {
        return counts;
    };
    for outcome in &report.outcomes {
        for read in outcome.result.as_ref().expect("per-source result ok") {
            if let ProgressMarker::Kafka { partition, .. } = &read.progress_end {
                *counts
                    .entry((outcome.source_index, *partition))
                    .or_default() += read.records.len();
            }
        }
    }
    counts
}

/// Raise `topic` to `partitions` partitions.
async fn add_partitions(topic: &str, partitions: usize) {
    use rdkafka::admin::{AdminClient, AdminOptions, NewPartitions};

    let admin: AdminClient<_> = build_client_config(&kafka_cfg(&bootstrap(), "vtop-it-admin"))
        .unwrap()
        .create()
        .expect("admin client");
    admin
        .create_partitions(
            &[NewPartitions::new(topic, partitions)],
            &AdminOptions::new(),
        )
        .await
        .expect("create_partitions call failed")
        .pop()
        .expect("one topic result")
        .expect("adding partitions failed");
}

/// Wait until the broker lists `partitions` partitions for `topic`, so a
/// producer or consumer that asks next sees them: like a new topic, new
/// partitions reach the broker's metadata a moment after the admin call
/// returns (review of #675).
fn wait_for_partitions(topic: &str, partitions: usize) {
    use rdkafka::consumer::{BaseConsumer, Consumer};
    let probe: BaseConsumer = build_client_config(&kafka_cfg(&bootstrap(), "vtop-it-probe"))
        .unwrap()
        .create()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        let listed = probe
            .fetch_metadata(Some(topic), std::time::Duration::from_secs(5))
            .ok()
            .and_then(|md| {
                md.topics()
                    .iter()
                    .find(|t| t.name() == topic)
                    .map(|t| t.partitions().len())
            })
            .unwrap_or_default();
        if listed >= partitions {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "precondition: the broker lists {partitions} partitions for {topic} (it lists {listed})"
        );
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
}

/// Wait until the broker no longer lists `topic`.
fn wait_for_partitions_gone(topic: &str) {
    use rdkafka::consumer::{BaseConsumer, Consumer};
    let probe: BaseConsumer = build_client_config(&kafka_cfg(&bootstrap(), "vtop-it-probe"))
        .unwrap()
        .create()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        let listed = probe
            .fetch_metadata(Some(topic), std::time::Duration::from_secs(5))
            .ok()
            .and_then(|md| {
                md.topics()
                    .iter()
                    .find(|t| t.name() == topic)
                    .map(|t| t.partitions().len())
            })
            .unwrap_or_default();
        if listed == 0 {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "precondition: the broker stops listing {topic} once it is deleted"
        );
        std::thread::sleep(std::time::Duration::from_millis(100));
    }
}

/// Write `n` records to one partition of `topic`.
fn produce_to(topic: &str, partition: i32, n: usize) {
    use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
    let producer: BaseProducer = build_client_config(&kafka_cfg(&bootstrap(), "vtop-it-producer"))
        .unwrap()
        .create()
        .expect("producer");
    for i in 0..n {
        let payload = format!("CEF:0|VTOP|IT|1.0|{i}|Grow|3|src=10.0.0.{}", i % 250);
        producer
            .send(
                BaseRecord::<(), str>::to(topic)
                    .partition(partition)
                    .payload(&payload),
            )
            .expect("enqueue produce");
    }
    producer
        .flush(std::time::Duration::from_secs(10))
        .expect("flush produce");
}

/// #675 follow-up: a partition added to a topic the adapter is already
/// reading. The partition list was cached for five minutes, so the new
/// partition was in no assignment and the stall check never saw it; and when
/// it was finally assigned at `Offset::Stored` under `latest`, it started at
/// its end and skipped every record written to it in between. It must be
/// found within the re-check interval and read from its beginning.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_partition_added_while_the_topic_is_read_is_read_from_its_start() {
    let (topic, _cleanup) = fresh_topic("grow", 0).await;
    let group = unique_group("grow");
    let mut cfg = kafka_cfg(&bootstrap(), &group);
    cfg.auto_offset_reset = "latest".into();
    let mut adapter = KafkaSource::new(cfg, TelemetryFormat::Cef).unwrap();
    let sources = vec![kafka_source(&topic)];

    let mut first_read = 0;
    let warmup = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while first_read == 0 {
        assert!(
            std::time::Instant::now() < warmup,
            "precondition: partition 0 is read"
        );
        produce_to(&topic, 0, 2);
        first_read += read_pass_by_partition(&mut adapter, &sources)
            .await
            .get(&(0, 0))
            .copied()
            .unwrap_or_default();
    }
    add_partitions(&topic, 2).await;
    wait_for_partitions(&topic, 2);
    produce_to(&topic, 1, 3);

    let started = std::time::Instant::now();
    let mut added_read = 0;
    while added_read < 3 && started.elapsed() < std::time::Duration::from_secs(60) {
        added_read += read_pass_by_partition(&mut adapter, &sources)
            .await
            .get(&(0, 1))
            .copied()
            .unwrap_or_default();
    }
    assert_eq!(
        added_read,
        3,
        "a partition added while the topic was read was not read from its start within {:?}",
        started.elapsed()
    );
}

/// #675 follow-up: a whole re-assign (here a new topic joins the read set)
/// assigned every partition still waiting at `Offset::Stored` again. Under
/// `latest`, a partition that had not delivered yet resolved at the NEW end
/// and skipped what was written to it since its first assign, and nothing
/// recovered it: its new start was the new end. It must be pinned where it
/// started first.
///
/// The test pauses quiet behind the adapter, as a dead fetcher looks, and the
/// renewal must clear that pause. It used to fail now and then with quiet
/// assigned at the right offset and paused: the adapter resumed after the
/// assign, and librdkafka discarded the resume as older than the assign's
/// fetch start. The adapter now resumes before it assigns.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn renewing_the_assignment_does_not_move_a_partition_that_started_at_the_end() {
    let (busy, _busy_cleanup) = fresh_topic("renew_busy", 0).await;
    let (quiet, _quiet_cleanup) = fresh_topic("renew_quiet", 0).await;
    let group = unique_group("renew");
    let mut cfg = kafka_cfg(&bootstrap(), &group);
    cfg.auto_offset_reset = "latest".into();
    let mut adapter = KafkaSource::new(cfg, TelemetryFormat::Cef).unwrap();
    let sources = vec![kafka_source(&busy), kafka_source(&quiet)];

    let mut busy_read = 0;
    let warmup = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while busy_read == 0 {
        assert!(
            std::time::Instant::now() < warmup,
            "precondition: the busy topic is read"
        );
        produce(&busy, 2);
        busy_read += read_pass(&mut adapter, &sources).await[0];
    }
    // #792: what reads quiet below must be the renewal, never the stall
    // check. With the check's 10 s window, a broker slow to start quiet's
    // renewed fetcher let the check re-assign it first, and the test failed
    // on runner speed. Held off past the test's own length, the check cannot
    // act on quiet here at all: a renewal that moved quiet to the new end
    // leaves its records unread and fails the first assertion below, and a
    // renewal that pinned it is read however slowly the broker starts it.
    // Set after the warm-up, which keeps the check as before.
    adapter.hold_off_stall_check_for(std::time::Duration::from_secs(600));
    // Quiet has delivered nothing; its fetcher stops before the records
    // arrive, so they are still waiting when the assignment is renewed.
    adapter
        .stop_fetcher_behind_the_adapter(&quiet, 0)
        .expect("stop quiet's fetcher");
    produce(&quiet, 3);

    let (extra, _extra_cleanup) = fresh_topic("renew_extra", 0).await;
    // Listed before it joins, so the next pass really renews the assignment
    // (a topic listed without partitions would leave the set unchanged).
    wait_for_partitions(&extra, 1);
    let sources = vec![
        kafka_source(&busy),
        kafka_source(&quiet),
        kafka_source(&extra),
    ];
    let started = std::time::Instant::now();
    // The renewal: the first pass with `extra` listed assigns again. Where
    // it assigned quiet decides between the two ways this can fail: past
    // the three records is a skip (they are never read), at the first of
    // them is a partition that has not delivered yet.
    let mut quiet_read = 0;
    let mut renewed = false;
    let mut assigned_at = None;
    while !renewed && quiet_read == 0 {
        assert!(
            started.elapsed() < std::time::Duration::from_secs(30),
            "the assignment was not renewed with the new topic within 30 s"
        );
        quiet_read += read_pass(&mut adapter, &sources).await[1];
        // `extra` is assigned at its beginning, so a known offset for it
        // says this pass renewed the assignment.
        if adapter.next_offset_expected(&extra, 0).is_some() {
            renewed = true;
            assigned_at = adapter.next_offset_expected(&quiet, 0);
        }
    }
    if quiet_read == 0 {
        assert_eq!(
            assigned_at,
            Some(0),
            "renewing the assignment assigned quiet at {}, not at the three records written \
             to it since it started at the end of the log (offsets 0 to 2): they would never \
             be read",
            assigned_at.map_or("the end of the log (no pinned offset)".to_string(), |at| {
                format!("offset {at}")
            })
        );
    }
    // Assigned at the records, they must arrive, however slowly the broker
    // starts the new fetcher.
    while quiet_read < 3 && started.elapsed() < std::time::Duration::from_secs(60) {
        quiet_read += read_pass(&mut adapter, &sources).await[1];
    }
    assert_eq!(
        quiet_read,
        3,
        "quiet was assigned at offset 0, at the three records written to it, so nothing \
         was skipped, but it delivered {quiet_read} of them within {:?}: its fetcher did \
         not run after the renewal (a pause left in place, or a fetcher that never \
         started; stall recoveries: {})",
        started.elapsed(),
        adapter.stall_recoveries()
    );
    assert_eq!(
        adapter.stall_recoveries(),
        0,
        "quiet was recovered by the stall check, not read through the renewal"
    );
}

/// Review of #675: a topic deleted while one of its partitions still waited
/// at the end of the log (`latest`, nothing delivered). The next pass renews
/// the assignment without it; the renewal pinned every waiting partition of
/// the LAST assignment first, the deleted one included, and asking the
/// broker about a deleted topic fails, so every pass failed and no topic was
/// read again until a restart. Only partitions that stay are pinned.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn deleting_a_topic_with_a_waiting_partition_does_not_stop_the_others() {
    let (busy, _busy_cleanup) = fresh_topic("deleted_busy", 0).await;
    let (gone, gone_cleanup) = fresh_topic("deleted_gone", 0).await;
    let group = unique_group("deleted");
    let mut cfg = kafka_cfg(&bootstrap(), &group);
    cfg.auto_offset_reset = "latest".into();
    let mut adapter = KafkaSource::new(cfg, TelemetryFormat::Cef).unwrap();
    let sources = vec![kafka_source(&busy), kafka_source(&gone)];

    let mut busy_read = 0;
    let warmup = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while busy_read == 0 {
        assert!(
            std::time::Instant::now() < warmup,
            "precondition: the busy topic is read"
        );
        produce(&busy, 2);
        busy_read += read_pass(&mut adapter, &sources).await[0];
    }
    // Drain what the warm-up wrote, so the count below is exactly what is
    // written after the deletion.
    while read_pass(&mut adapter, &sources).await[0] > 0 {}
    // Gone from the broker's metadata, as discovery would then see it.
    drop(gone_cleanup);
    wait_for_partitions_gone(&gone);
    let sources = vec![kafka_source(&busy)];
    produce(&busy, 3);

    let started = std::time::Instant::now();
    let mut after = 0;
    while after < 3 && started.elapsed() < std::time::Duration::from_secs(20) {
        after += read_pass(&mut adapter, &sources).await[0];
    }
    assert_eq!(
        after,
        3,
        "after {gone} was deleted, {busy} was not read again within {:?}",
        started.elapsed()
    );
}

// ---- topic ids: which incarnation of a topic a range was read from ---------

/// What one read of `topic` through a new adapter records: the topic id of the
/// read's start and end markers (which must agree), and the end offset.
async fn read_topic_id(topic: &str) -> (Option<String>, i64) {
    let mut adapter = KafkaSource::new(
        kafka_cfg(&bootstrap(), &unique_group("topic-id")),
        TelemetryFormat::Cef,
    )
    .unwrap();
    let src = kafka_source(topic);
    let reads = through_warm_up!(
        "read failed",
        adapter
            .read_batch_candidates(&src, 100, 1 << 20, std::time::Duration::from_secs(10))
            .await
    );
    let read = reads
        .iter()
        .find(|r| !r.records.is_empty())
        .unwrap_or_else(|| panic!("a read of {topic} returned no records"));
    match (&read.progress_start, &read.progress_end) {
        (
            ProgressMarker::Kafka {
                topic_id: start_id, ..
            },
            ProgressMarker::Kafka {
                topic_id: end_id,
                end_offset,
                ..
            },
        ) => {
            assert_eq!(start_id, end_id, "one read, one topic id");
            (end_id.clone(), *end_offset)
        }
        other => panic!("expected Kafka markers, got {other:?}"),
    }
}

/// The ledger tells a topic deleted and recreated under the same name from the
/// old one by the topic id the markers record, because the offsets of the two
/// logs overlap. The broker (Kafka 2.8 and later) gives each incarnation its
/// own UUID: a read records it, it is the same for the same topic, and a topic
/// created again under the name has another.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_read_records_the_topic_id_and_a_recreated_topic_has_another() {
    let topic = fresh_topic_name("topic_id");
    let first = create_topic(&topic).await;
    produce(&topic, 3);
    let (id, end) = read_topic_id(&topic).await;
    let id = id.expect("the broker gave the topic an id, which the markers of a read record");
    assert_eq!(id.len(), 22, "a UUID as Kafka prints it: {id}");
    assert_eq!(end, 2, "offsets 0 to 2 were written");
    let (again, _) = read_topic_id(&topic).await;
    assert_eq!(
        again.as_deref(),
        Some(id.as_str()),
        "the same topic has the same id on every read"
    );

    // Deleted and created again under the same name: offsets start from zero.
    drop(first);
    wait_for_partitions_gone(&topic);
    let _second = create_topic(&topic).await;
    produce(&topic, 3);
    let (recreated, end) = read_topic_id(&topic).await;
    assert_eq!(end, 2, "the new log numbers its offsets from zero again");
    let recreated = recreated.expect("the recreated topic has an id");
    assert_ne!(
        recreated, id,
        "a recreated topic must have another id, or its rows could not be told from the old \
         topic's"
    );
}

/// A topic of `partitions` partitions; deleted when the guard is dropped.
async fn create_topic_of(topic: &str, partitions: usize) -> TopicCleanup {
    let cleanup = create_topic(topic).await;
    if partitions > 1 {
        add_partitions(topic, partitions).await;
    }
    wait_for_partitions(topic, partitions);
    cleanup
}

/// Delete `topic` and create it again under its name with as many partitions
/// as `records` names, each filled with its number of records from offset 0.
async fn recreate_topic(topic: &str, old: TopicCleanup, records: &[usize]) -> TopicCleanup {
    drop(old);
    wait_for_partitions_gone(topic);
    let cleanup = create_topic_of(topic, records.len()).await;
    fill(topic, records);
    cleanup
}

fn fill(topic: &str, records: &[usize]) {
    for (partition, &n) in (0..).zip(records) {
        if n > 0 {
            produce_to(topic, partition, n);
        }
    }
}

/// How often each offset is in a committed range read under topic id `id`,
/// per partition.
async fn archived_of(
    engine: &vtop_cli::Engine,
    id: &str,
) -> std::collections::BTreeMap<i32, std::collections::BTreeMap<i64, usize>> {
    let mut archived = std::collections::BTreeMap::new();
    for row in engine.store.list_batches().await.unwrap() {
        if row.state != vtop_core::state_machine::BatchState::SourceCommitted {
            continue;
        }
        let (
            ProgressMarker::Kafka { start_offset, .. },
            ProgressMarker::Kafka {
                partition,
                end_offset,
                topic_id,
                ..
            },
        ) = (&row.progress_start, &row.progress_end)
        else {
            panic!("Kafka markers: {row:?}");
        };
        if topic_id.as_deref() != Some(id) {
            continue;
        }
        let of_partition: &mut std::collections::BTreeMap<i64, usize> =
            archived.entry(*partition).or_default();
        for offset in *start_offset..=*end_offset {
            *of_partition.entry(offset).or_default() += 1;
        }
    }
    archived
}

/// Every committed range as `partition[start-end] of <topic id>`, in the order
/// it was read: with a missing record it shows where the engine went on.
async fn all_archived(engine: &vtop_cli::Engine) -> Vec<String> {
    let mut rows = engine.store.list_batches().await.unwrap();
    rows.retain(|row| row.state == vtop_core::state_machine::BatchState::SourceCommitted);
    rows.sort_by(|a, b| a.created_at.cmp(&b.created_at));
    rows.iter()
        .map(|row| match (&row.progress_start, &row.progress_end) {
            (
                ProgressMarker::Kafka { start_offset, .. },
                ProgressMarker::Kafka {
                    partition,
                    end_offset,
                    topic_id,
                    ..
                },
            ) => format!("{partition}[{start_offset}-{end_offset}] of {topic_id:?}"),
            other => panic!("Kafka markers: {other:?}"),
        })
        .collect()
}

/// Run passes until the ledger holds every one of `records` (a number per
/// partition, from offset 0) as archived from the topic with id `id`. Two
/// minutes and a half: an engine that saw nothing of the recreation asks for
/// the id once a minute.
async fn archive_all_of(engine: &mut vtop_cli::Engine, id: &str, records: &[usize]) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(150);
    loop {
        // A pass can fail while the topic is being replaced, or on a store
        // the test broke; `run` goes on, and so does this.
        if let Err(e) = engine.process_once(SOURCE).await {
            eprintln!("a pass failed: {e}");
        }
        let archived = archived_of(engine, id).await;
        let missing: Vec<(i32, Vec<i64>)> = (0..)
            .zip(records)
            .map(|(partition, &n)| {
                let of_partition = archived.get(&partition);
                let not_there =
                    |offset: &i64| of_partition.is_none_or(|have| !have.contains_key(offset));
                let n = i64::try_from(n).unwrap();
                (partition, (0..n).filter(not_there).collect())
            })
            .filter(|(_, missing): &(i32, Vec<i64>)| !missing.is_empty())
            .collect();
        if missing.is_empty() {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "records of the topic with id {id} are not archived, by partition: {missing:?}; \
             archived are {:?}",
            all_archived(engine).await
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

/// The id of `topic` now; it needs a record.
async fn id_of(topic: &str) -> String {
    let (id, _) = read_topic_id(topic).await;
    id.expect("the broker gave the topic an id")
}

/// An engine as [`engine_on`] makes it, with `auto.offset.reset` and a batch
/// size of its own, over a store that outlives it.
async fn engine_over(
    dir: &std::path::Path,
    topic: &str,
    group: &str,
    reset: &str,
    mock: &std::sync::Arc<vtop_upload::MockBackend>,
) -> vtop_cli::Engine {
    capture_adapter_warnings();
    let db = format!("sqlite://{}", dir.join("state.db").display());
    let mut cfg =
        vtop_cli::testkit::file_config(dir.join("work").to_str().unwrap(), &db, vec![], "mock");
    cfg.sources.file = None;
    let mut kafka = kafka_cfg(&bootstrap(), group);
    kafka.topic_include_regex = format!("^{topic}$");
    kafka.auto_offset_reset = reset.into();
    cfg.sources.kafka = Some(kafka);
    cfg.batching.source_poll_wait_ms = 1_000;
    cfg.batching.max_records = 10;
    let mut engine =
        vtop_cli::Engine::new(cfg, vtop_core::config::StreamsConfig { streams: vec![] })
            .await
            .expect("the engine starts");
    engine.backend = mock.clone();
    engine.recover().await.expect("recovery");
    engine
}

/// #727: a topic is deleted and created again while the engine runs, and the
/// new log is already longer than the old one's position when the engine next
/// reads it. The broker answers the old position without any error, so the
/// engine went on there: partition 0's first 20 records were never read, and
/// nothing said so. Partition 1's new log is shorter than its old position,
/// and partition 2 was empty before: all three must be archived from their
/// beginning. A restart then reads on, and reads nothing again.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_topic_recreated_under_a_running_engine_is_read_from_its_beginning() {
    let topic = fresh_topic_name("recreated_running");
    let old = create_topic_of(&topic, 3).await;
    fill(&topic, &[20, 5, 0]);
    let old_id = id_of(&topic).await;
    let group = unique_group("recreated-running");
    let dir = tempfile::tempdir().unwrap();
    let mock = std::sync::Arc::new(vtop_upload::MockBackend::new());
    let mut engine = engine_over(dir.path(), &topic, &group, "earliest", &mock).await;
    archive_all_of(&mut engine, &old_id, &[20, 5, 0]).await;

    let records = [30, 3, 10];
    let _new = recreate_topic(&topic, old, &records).await;
    let new_id = id_of(&topic).await;
    archive_all_of(&mut engine, &new_id, &records).await;
    drop(engine);

    let mut engine = engine_over(dir.path(), &topic, &group, "earliest", &mock).await;
    fill(&topic, &[5, 0, 0]);
    archive_all_of(&mut engine, &new_id, &[35, 3, 10]).await;
    let archived = archived_of(&engine, &new_id).await;
    assert!(
        archived.values().flat_map(|p| p.values()).all(|&n| n == 1),
        "the new topic is archived once under its own id: {archived:?}"
    );
}

/// #727: a batch failed and its range waits to be read again when the topic is
/// deleted and created again. The range is lost with its topic. The engine
/// believed the id it held for up to a minute, so it read those offsets of the
/// new topic, committed them as the failed range, and named no loss; the audit
/// then found the old topic whole. It must count the range and archive nothing
/// of the new topic under the old id.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_failed_range_of_a_recreated_topic_is_counted_and_not_read_from_the_new_one() {
    let topic = fresh_topic_name("recreated_failed");
    let old = create_topic_of(&topic, 1).await;
    fill(&topic, &[10]);
    let old_id = id_of(&topic).await;
    let group = unique_group("recreated-failed");
    let dir = tempfile::tempdir().unwrap();
    let mock = std::sync::Arc::new(vtop_upload::MockBackend::new().with_throttled_manifest_puts(1));
    let mut engine = engine_over(dir.path(), &topic, &group, "earliest", &mock).await;
    let (start, end, _) = fail_first_window(&mut engine, &mock).await;
    assert_eq!((start, end), (0, 9), "precondition");
    let refused = || {
        vtop_core::telemetry::init()
            .unwrap()
            .source_replay_refused_total
            .with_label_values(&["default", "kafka"])
            .get()
    };
    let before = refused();

    let _new = recreate_topic(&topic, old, &[30]).await;
    let new_id = id_of(&topic).await;
    // One pass is enough to know.
    if let Err(e) = engine.process_once(SOURCE).await {
        eprintln!("a pass failed: {e}");
    }
    assert!(refused() > before, "the lost range is counted at once");
    archive_all_of(&mut engine, &new_id, &[30]).await;
    let of_old = archived_of(&engine, &old_id).await;
    assert!(
        of_old.is_empty(),
        "committed as the old topic's: {of_old:?}"
    );
    let archived = archived_of(&engine, &new_id).await;
    assert!(archived[&0].values().all(|&n| n == 1), "{archived:?}");
}

/// Recovery cannot hold the old 50-record batch with a ten-record limit.
/// After one small batch, the rest of the failed range must still be checked
/// against the topic id even though there is no longer a cut to rebuild, and
/// the rest is what is named as lost and counted.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_topic_recreated_during_recovery_of_an_oversized_failed_range() {
    let topic = fresh_topic_name("recreated_large");
    let old = create_topic_of(&topic, 1).await;
    fill(&topic, &[50]);
    let old_id = id_of(&topic).await;
    let group = unique_group("recreated-large");
    let dir = tempfile::tempdir().unwrap();
    let mock = std::sync::Arc::new(vtop_upload::MockBackend::new().with_throttled_manifest_puts(1));
    let mut engine = engine_over(dir.path(), &topic, &group, "earliest", &mock).await;
    engine.config.batching.max_records = 50;
    let (start, end, _) = fail_first_window(&mut engine, &mock).await;
    assert_eq!((start, end), (0, 49), "precondition");
    drop(engine);

    let mut restarted = engine_over(dir.path(), &topic, &group, "earliest", &mock).await;
    commit_through(&mut restarted, 9).await;
    let before = archived_of(&restarted, &old_id).await;
    assert_eq!(before[&0].len(), 10, "only the first batch was read");
    // The loss is counted under a tenant of its own.
    restarted.config.engine.tenant = group.clone();
    let (errors, _guard) = Errors::capture();
    let _new = recreate_topic(&topic, old, &[60]).await;
    let new_id = id_of(&topic).await;
    archive_all_of(&mut restarted, &new_id, &[60]).await;
    assert_eq!(
        archived_of(&restarted, &old_id).await,
        before,
        "the replacement topic must not complete the oversized failed range"
    );
    let named = errors.lines_with("was to be read again, and its topic was deleted");
    assert_eq!(named.len(), 1, "the lost rest is named once: {named:?}");
    assert!(
        named[0].ends_with(" range=p0-10-49"),
        "what is not archived, and no more: {named:?}"
    );
    let counted = vtop_core::telemetry::init()
        .unwrap()
        .source_replay_refused_total
        .with_label_values(&[group.as_str(), "kafka"])
        .get();
    assert_eq!(counted, 1, "and counted once");
}

/// The log lines of this thread, on which a `#[tokio::test]` runs all of its
/// tasks.
#[derive(Clone, Default)]
struct Errors(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl std::io::Write for Errors {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Errors {
    /// Until the guard drops.
    fn capture() -> (Self, tracing::subscriber::DefaultGuard) {
        Self::capture_from(tracing::Level::ERROR)
    }

    /// Of `level` and above.
    fn capture_from(level: tracing::Level) -> (Self, tracing::subscriber::DefaultGuard) {
        let errors = Self::default();
        let writer = errors.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .with_max_level(level)
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        // An event another test reached first can be cached as wanted by nobody.
        tracing::callsite::rebuild_interest_cache();
        (errors, guard)
    }

    fn lines_with(&self, phrase: &str) -> Vec<String> {
        let written = self.0.lock().unwrap();
        let written = String::from_utf8_lossy(&written);
        let lines = written.lines().filter(|line| line.contains(phrase));
        lines.map(str::to_owned).collect()
    }
}

/// Audit K6: a topic that was deleted, or that the engine may no longer
/// describe, is only missing from the brokers' list, and no read fails. The
/// next start names the ones the ledger knows, once, and says so when there is
/// no topic at all.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_start_names_the_topics_of_its_ledger_that_are_not_listed() {
    let (gone, gone_cleanup) = fresh_topic("not_listed", 5).await;
    let (stays, stays_cleanup) = fresh_topic("still_listed", 5).await;
    let both = format!("({gone}|{stays})");
    let group = unique_group("not-listed");
    let dir = tempfile::tempdir().unwrap();
    let mock = std::sync::Arc::new(vtop_upload::MockBackend::new());
    let mut engine = engine_over(dir.path(), &both, &group, "earliest", &mock).await;
    for pass in 0.. {
        assert!(pass < 20, "precondition: both topics are archived");
        through_warm_up!(
            "a read pass",
            engine
                .process_once(vtop_core::types::SourceType::Kafka)
                .await
        );
        if committed_kafka(&engine).await.len() == 2 {
            break;
        }
    }
    drop(engine);
    drop(gone_cleanup);
    wait_for_partitions_gone(&gone);

    let not_listed = "that the brokers do not list";
    let nothing = "no kafka topic to read";
    {
        let (lines, _guard) = Errors::capture_from(tracing::Level::WARN);
        let mut engine = engine_over(dir.path(), &both, &group, "earliest", &mock).await;
        for _ in 0..3 {
            through_warm_up!(
                "a read pass",
                engine
                    .process_once(vtop_core::types::SourceType::Kafka)
                    .await
            );
        }
        let said = lines.lines_with(not_listed);
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].contains(&gone), "{said:?}");
        assert!(!said[0].contains(&stays), "{said:?}");
        assert!(lines.lines_with(nothing).is_empty());
    }
    drop(stays_cleanup);
    wait_for_partitions_gone(&stays);
    let (lines, _guard) = Errors::capture_from(tracing::Level::WARN);
    let mut engine = engine_over(dir.path(), &both, &group, "earliest", &mock).await;
    engine
        .process_once(vtop_core::types::SourceType::Kafka)
        .await
        .expect("nothing to read is not an error");
    let said = lines.lines_with(not_listed);
    assert!(
        said.len() == 1 && said[0].contains(&gone) && said[0].contains(&stays),
        "{said:?}"
    );
    assert_eq!(lines.lines_with(nothing).len(), 1);
}

/// The first batch of a partition fails, and the topic is recreated empty while
/// the engine is stopped. The next start learns of it, and nothing of the new
/// topic is in the ledger yet: the lost range must be named all the same, and
/// what the new topic gets later is read from its beginning.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_restart_over_an_empty_replacement_topic_names_the_lost_range() {
    use vtop_core::state_machine::BatchState;
    let topic = fresh_topic_name("recreated_empty");
    let old = create_topic_of(&topic, 2).await;
    fill(&topic, &[10, 0]);
    let old_id = id_of(&topic).await;
    let group = unique_group("recreated-empty");
    let dir = tempfile::tempdir().unwrap();
    let mock = std::sync::Arc::new(vtop_upload::MockBackend::new());
    let mut engine = engine_over(dir.path(), &topic, &group, "earliest", &mock).await;
    archive_all_of(&mut engine, &old_id, &[10]).await;
    produce_to(&topic, 1, 10);
    let failing =
        std::sync::Arc::new(vtop_upload::MockBackend::new().with_throttled_manifest_puts(1));
    let (start, end, _) = fail_first_window(&mut engine, &failing).await;
    assert_eq!((start, end), (0, 9), "precondition");
    drop(engine);

    let _new = recreate_topic(&topic, old, &[0, 0]).await;
    let mut engine = engine_over(dir.path(), &topic, &group, "earliest", &mock).await;
    let rows = engine.store.list_batches().await.unwrap();
    let retired = |row: &&vtop_state::BatchRecord| row.state == BatchState::Superseded;
    assert_eq!(rows.iter().filter(retired).count(), 1, "{rows:?}");
    for row in &rows {
        let ProgressMarker::Kafka { topic_id, .. } = &row.progress_end else {
            panic!("{row:?}");
        };
        assert_eq!(topic_id.as_deref(), Some(old_id.as_str()), "precondition");
    }
    let units = vtop_cli::coverage::audit(rows);
    let lost: Vec<_> = units.iter().filter(|unit| unit.has_findings()).collect();
    assert_eq!(lost.len(), 1, "{units:?}");
    let hole = &lost[0].failed_holes[0];
    assert_eq!((hole.start, hole.end), (0, 10), "{units:?}");
    let named = lost[0].unit.to_string();
    assert!(
        named.contains("[1]") && named.contains(&old_id),
        "the partition and the old topic's id: {named}"
    );

    fill(&topic, &[3, 12]);
    let new_id = id_of(&topic).await;
    archive_all_of(&mut engine, &new_id, &[3, 12]).await;
}

/// A range failed, and its topic is gone, so the broker says nothing of its id
/// and the range waits. The other topic is read meanwhile. Once the topic is
/// there again, under another id, the range is given up and the new topic read.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn another_topic_is_read_while_a_failed_range_waits_for_its_topics_id() {
    let waits = fresh_topic_name("waits");
    let read = fresh_topic_name("read_on");
    let old = create_topic_of(&waits, 1).await;
    let _read = create_topic_of(&read, 1).await;
    fill(&waits, &[10]);
    let old_id = id_of(&waits).await;
    let group = unique_group("one-waits");
    let dir = tempfile::tempdir().unwrap();
    let mock = std::sync::Arc::new(vtop_upload::MockBackend::new().with_throttled_manifest_puts(1));
    let both = format!("({waits}|{read})");
    let mut engine = engine_over(dir.path(), &both, &group, "earliest", &mock).await;
    let (start, end, _) = fail_first_window(&mut engine, &mock).await;
    assert_eq!((start, end), (0, 9), "precondition");

    drop(old);
    wait_for_partitions_gone(&waits);
    for round in 1..=3 {
        fill(&read, &[10]);
        let read_id = id_of(&read).await;
        archive_all_of(&mut engine, &read_id, &[10 * round]).await;
        assert_eq!(
            engine.partitions_waiting(&SOURCE),
            [format!("{waits}[0]")],
            "round {round}"
        );
    }

    let _new = create_topic_of(&waits, 1).await;
    fill(&waits, &[30]);
    let new_id = id_of(&waits).await;
    archive_all_of(&mut engine, &new_id, &[30]).await;
    let of_old = archived_of(&engine, &old_id).await;
    assert!(
        of_old.is_empty(),
        "committed as the old topic's: {of_old:?}"
    );
    assert!(engine.partitions_waiting(&SOURCE).is_empty());
}

/// #727: the same, with the topic recreated after the first half of the failed
/// range was read again. The broker had said then that the topic is the same
/// one, so only a question after the read can tell.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_topic_recreated_while_a_failed_range_is_read_again_does_not_complete_it() {
    let topic = fresh_topic_name("recreated_reread");
    let old = create_topic_of(&topic, 1).await;
    fill(&topic, &[20]);
    let group = unique_group("recreated-reread");
    let mut adapter =
        KafkaSource::new(kafka_cfg(&bootstrap(), &group), TelemetryFormat::Cef).unwrap();
    let source = [kafka_source(&topic)];

    /// The next records read: their markers, or `None` after two minutes.
    async fn next(
        adapter: &mut KafkaSource,
        source: &[DiscoveredSource],
        max_records: usize,
    ) -> Option<(ProgressMarker, ProgressMarker)> {
        capture_adapter_warnings();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
        while std::time::Instant::now() < deadline {
            let wait = std::time::Duration::from_secs(1);
            let report = adapter
                .read_all_batch_candidates(source, max_records, 1 << 20, wait)
                .await;
            let reads = match report {
                Ok(report) => report.outcomes.into_iter().filter_map(|o| o.result.ok()),
                Err(e) => {
                    eprintln!("a pass failed: {e}");
                    continue;
                }
            };
            if let Some(read) = reads.flatten().find(|read| !read.records.is_empty()) {
                return Some((read.progress_start, read.progress_end));
            }
        }
        None
    }
    let of = |marker: &ProgressMarker| match marker {
        ProgressMarker::Kafka {
            end_offset,
            topic_id,
            ..
        } => (*end_offset, topic_id.clone().expect("the broker gives ids")),
        other => panic!("{other:?}"),
    };

    let (start, end) = next(&mut adapter, &source, 1000).await.expect("records");
    let (last, old_id) = of(&end);
    assert_eq!((of(&start).0, last), (0, 19), "precondition");
    adapter.replay_from_marker(&start).await.unwrap();
    let range = vtop_adapters::ReplayRange { start, end };
    assert_eq!(adapter.bound_replays(&[range]), vec![true]);
    let (start, end) = next(&mut adapter, &source, 10).await.expect("the range");
    assert_eq!((of(&start), of(&end)), ((0, old_id.clone()), (9, old_id)));

    let _new = recreate_topic(&topic, old, &[30]).await;
    let new_id = id_of(&topic).await;
    let (start, end) = next(&mut adapter, &source, 10).await.expect("records");
    assert_eq!(
        (of(&start), of(&end)),
        ((0, new_id.clone()), (9, new_id)),
        "records of the new topic complete no range of the old one"
    );
}

/// #727: the same while the engine is stopped, with more partitions than
/// before, with fewer, and with each `auto.offset.reset`. The group's offset
/// is the old log's (20), so a start that followed it skipped the new log's
/// first records; one that followed `latest` skipped all of them. The
/// partition the old topic did not have is not at its end either.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_topic_recreated_while_the_engine_is_stopped_is_read_from_its_beginning() {
    let cases: [(&str, &[usize]); 3] = [
        ("earliest", &[30, 3, 10]),
        ("latest", &[30, 3, 10]),
        ("latest", &[30]),
    ];
    for (reset, records) in cases {
        let topic = fresh_topic_name("recreated_stopped");
        let old = create_topic_of(&topic, 2).await;
        fill(&topic, &[20, 5]);
        let old_id = id_of(&topic).await;
        let group = unique_group("recreated-stopped");
        let dir = tempfile::tempdir().unwrap();
        let mock = std::sync::Arc::new(vtop_upload::MockBackend::new());
        let mut engine = engine_over(dir.path(), &topic, &group, "earliest", &mock).await;
        archive_all_of(&mut engine, &old_id, &[20, 5]).await;
        drop(engine);
        assert_eq!(group_offset(&topic, &group), 20, "precondition");

        let _new = recreate_topic(&topic, old, records).await;
        let new_id = id_of(&topic).await;
        eprintln!(
            "auto.offset.reset={reset}, now {} partitions",
            records.len()
        );
        let mut engine = engine_over(dir.path(), &topic, &group, reset, &mock).await;
        archive_all_of(&mut engine, &new_id, records).await;
    }
}

/// #727: the group's offset is gone when the engine starts again (the group
/// was deleted, or the offset expired), and records came since. Under `latest`
/// the engine started at the end of the log and never read them. It goes on
/// from the ledger. Under `earliest` it reads the log from its start, which is
/// what deleting the group asks for.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_restart_without_the_groups_offset_skips_nothing() {
    use rdkafka::admin::{AdminClient, AdminOptions};
    for (reset, copies) in [("latest", 1), ("earliest", 2)] {
        let topic = fresh_topic_name("group_gone");
        let _topic = create_topic_of(&topic, 1).await;
        fill(&topic, &[20]);
        let id = id_of(&topic).await;
        let group = unique_group("group-gone");
        let dir = tempfile::tempdir().unwrap();
        let mock = std::sync::Arc::new(vtop_upload::MockBackend::new());
        let mut engine = engine_over(dir.path(), &topic, &group, "earliest", &mock).await;
        archive_all_of(&mut engine, &id, &[20]).await;
        drop(engine);
        assert_eq!(group_offset(&topic, &group), 20, "precondition");

        let admin: AdminClient<_> = build_client_config(&kafka_cfg(&bootstrap(), &group))
            .unwrap()
            .create()
            .unwrap();
        let deleted = admin.delete_groups(&[&group], &AdminOptions::new()).await;
        assert!(deleted.expect("delete_groups")[0].is_ok());
        assert_eq!(group_offset_if_any(&topic, &group), None, "precondition");
        fill(&topic, &[30]);

        let mut engine = engine_over(dir.path(), &topic, &group, reset, &mock).await;
        archive_all_of(&mut engine, &id, &[50]).await;
        let archived = archived_of(&engine, &id).await;
        for (offset, n) in &archived[&0] {
            let expected = if *offset < 20 { copies } else { 1 };
            assert_eq!(*n, expected, "{reset}, offset {offset}: {archived:?}");
        }
        if reset == "earliest" {
            continue;
        }

        // Whoever wants the end of the log takes a group that was never used.
        drop(engine);
        let group = unique_group("never-used");
        let mut engine = engine_over(dir.path(), &topic, &group, reset, &mock).await;
        for _ in 0..8 {
            engine.process_once(SOURCE).await.expect("a pass");
        }
        assert_eq!(archived_of(&engine, &id).await, archived, "nothing old");
        fill(&topic, &[5]);
        archive_all_of(&mut engine, &id, &[55]).await;
        let archived = archived_of(&engine, &id).await;
        assert!(archived[&0].values().all(|n| *n == 1), "{archived:?}");
    }
}

/// Some passes over a topic nothing new is written to: enough to start every
/// partition.
async fn quiet_passes(engine: &mut vtop_cli::Engine) {
    for _ in 0..8 {
        if let Err(e) = engine.process_once(SOURCE).await {
            eprintln!("a pass failed: {e}");
        }
    }
}

/// Run passes until exactly the offsets `wanted` names, per partition, are
/// archived from the topic with id `id`, each once.
async fn archive_only(
    engine: &mut vtop_cli::Engine,
    id: &str,
    wanted: &[(i32, std::ops::Range<i64>)],
) {
    let once = |offsets: &std::ops::Range<i64>| offsets.clone().map(|at| (at, 1)).collect();
    let wanted: std::collections::BTreeMap<i32, std::collections::BTreeMap<i64, usize>> =
        wanted.iter().map(|(p, of)| (*p, once(of))).collect();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while archived_of(engine, id).await != wanted {
        assert!(
            std::time::Instant::now() < deadline,
            "wanted are {wanted:?}; archived are {:?}",
            all_archived(engine).await
        );
        if let Err(e) = engine.process_once(SOURCE).await {
            eprintln!("a pass failed: {e}");
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    quiet_passes(engine).await;
    assert_eq!(archived_of(engine, id).await, wanted, "and nothing more");
}

/// Under `latest` the end of the log counts at the FIRST start of a group.
/// The engine is stopped, twice, before a partition had a record, and records
/// come while it is down. Neither the ledger nor the group knew the partition,
/// so each start began at the end of the log as it was then.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn under_latest_a_restart_before_the_first_record_skips_nothing() {
    let topic = fresh_topic_name("latest_quiet");
    let _topic = create_topic_of(&topic, 2).await;
    fill(&topic, &[5]);
    let id = id_of(&topic).await;
    let group = unique_group("latest-quiet");
    let dir = tempfile::tempdir().unwrap();
    let mock = std::sync::Arc::new(vtop_upload::MockBackend::new());
    for _ in 0..2 {
        let mut engine = engine_over(dir.path(), &topic, &group, "latest", &mock).await;
        quiet_passes(&mut engine).await;
        assert!(all_archived(&engine).await.is_empty(), "nothing old");
    }

    fill(&topic, &[10, 12]);
    let mut engine = engine_over(dir.path(), &topic, &group, "latest", &mock).await;
    archive_only(&mut engine, &id, &[(0, 5..15), (1, 0..12)]).await;
}

/// The same, but records were read and not archived yet when the process was
/// killed: no row names them.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn under_latest_records_read_and_not_archived_before_a_kill_are_read_again() {
    let topic = fresh_topic_name("latest_killed");
    let _topic = create_topic_of(&topic, 1).await;
    fill(&topic, &[5]);
    let id = id_of(&topic).await;
    let group = unique_group("latest-killed");
    let mut cfg = kafka_cfg(&bootstrap(), &group);
    cfg.auto_offset_reset = "latest".into();
    let mut adapter = KafkaSource::new(cfg, TelemetryFormat::Cef).unwrap();
    let sources = [kafka_source(&topic)];
    for _ in 0..12 {
        assert_eq!(read_pass(&mut adapter, &sources).await, [0], "nothing old");
    }
    fill(&topic, &[10]);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let mut read = 0;
    while read < 10 {
        assert!(std::time::Instant::now() < deadline, "precondition: read");
        read += read_pass(&mut adapter, &sources).await[0];
    }
    drop(adapter);

    let dir = tempfile::tempdir().unwrap();
    let mock = std::sync::Arc::new(vtop_upload::MockBackend::new());
    let mut engine = engine_over(dir.path(), &topic, &group, "latest", &mock).await;
    archive_only(&mut engine, &id, &[(0, 5..15)]).await;
}

/// A partition is added, and written to, while the engine is stopped. One added
/// while it runs is read from its beginning, and so must this be, whether the
/// group has archived something of the topic already or only started it.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn under_latest_a_partition_added_while_stopped_is_read_from_its_beginning() {
    for busy in [true, false] {
        let topic = fresh_topic_name("latest_grown");
        let _topic = create_topic_of(&topic, 1).await;
        fill(&topic, &[5]);
        let id = id_of(&topic).await;
        let group = unique_group("latest-grown");
        let dir = tempfile::tempdir().unwrap();
        let mock = std::sync::Arc::new(vtop_upload::MockBackend::new());
        let mut engine = engine_over(dir.path(), &topic, &group, "latest", &mock).await;
        quiet_passes(&mut engine).await;
        let mut wanted = Vec::new();
        if busy {
            fill(&topic, &[10]);
            wanted.push((0, 5..15));
            archive_only(&mut engine, &id, &wanted).await;
        }
        drop(engine);

        add_partitions(&topic, 2).await;
        wait_for_partitions(&topic, 2);
        produce_to(&topic, 1, 20);
        eprintln!("something archived before: {busy}");
        let mut engine = engine_over(dir.path(), &topic, &group, "latest", &mock).await;
        wanted.push((1, 0..20));
        archive_only(&mut engine, &id, &wanted).await;
    }
}

/// The first batch of a partition fails and the engine is stopped. Its row
/// brings the range back, and what came after it is read too.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn under_latest_a_failed_first_batch_is_read_again_after_a_restart() {
    let topic = fresh_topic_name("latest_failed");
    let _topic = create_topic_of(&topic, 1).await;
    fill(&topic, &[5]);
    let id = id_of(&topic).await;
    let group = unique_group("latest-failed");
    let dir = tempfile::tempdir().unwrap();
    let mock = std::sync::Arc::new(vtop_upload::MockBackend::new());
    let mut engine = engine_over(dir.path(), &topic, &group, "latest", &mock).await;
    quiet_passes(&mut engine).await;
    fill(&topic, &[10]);
    let throttled = vtop_upload::MockBackend::new().with_throttled_manifest_puts(1000);
    let throttled = std::sync::Arc::new(throttled);
    let (start, end, _) = fail_first_window(&mut engine, &throttled).await;
    assert_eq!((start, end), (5, 14));
    drop(engine);

    fill(&topic, &[10]);
    let mut engine = engine_over(dir.path(), &topic, &group, "latest", &mock).await;
    archive_only(&mut engine, &id, &[(0, 5..25)]).await;
}

/// A topic whose partitions were started and had no record is deleted and
/// created again: while the engine runs, and while it is stopped, where a row
/// of another partition names the old topic. All of the new one is read.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn under_latest_a_recreated_topic_with_a_quiet_partition_is_read_from_its_beginning() {
    for stopped in [true, false] {
        let topic = fresh_topic_name("latest_recreated");
        let old = create_topic_of(&topic, 2).await;
        fill(&topic, &[5, 5]);
        let old_id = id_of(&topic).await;
        let group = unique_group("latest-recreated");
        let dir = tempfile::tempdir().unwrap();
        let mock = std::sync::Arc::new(vtop_upload::MockBackend::new());
        let mut engine = engine_over(dir.path(), &topic, &group, "latest", &mock).await;
        quiet_passes(&mut engine).await;
        if stopped {
            fill(&topic, &[10]);
            archive_only(&mut engine, &old_id, &[(0, 5..15)]).await;
            drop(engine);
            let _new = recreate_topic(&topic, old, &[30, 30]).await;
            let new_id = id_of(&topic).await;
            let mut engine = engine_over(dir.path(), &topic, &group, "latest", &mock).await;
            archive_only(&mut engine, &new_id, &[(0, 0..30), (1, 0..30)]).await;
            continue;
        }
        let _new = recreate_topic(&topic, old, &[30, 30]).await;
        let new_id = id_of(&topic).await;
        eprintln!("the group has {:?}", group_offset_if_any(&topic, &group));
        archive_all_of(&mut engine, &new_id, &[30, 30]).await;
    }
}

/// `earliest` is as it was: a start commits nothing for the group, and a
/// partition nothing was archived of is read from the start of its log.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn under_earliest_a_start_commits_nothing_and_a_restart_reads_all() {
    let topic = fresh_topic_name("earliest_quiet");
    let _topic = create_topic_of(&topic, 1).await;
    let group = unique_group("earliest-quiet");
    let dir = tempfile::tempdir().unwrap();
    let mock = std::sync::Arc::new(vtop_upload::MockBackend::new());
    let mut engine = engine_over(dir.path(), &topic, &group, "earliest", &mock).await;
    quiet_passes(&mut engine).await;
    drop(engine);
    assert_eq!(group_offset_if_any(&topic, &group), None);

    fill(&topic, &[10]);
    let id = id_of(&topic).await;
    add_partitions(&topic, 2).await;
    wait_for_partitions(&topic, 2);
    produce_to(&topic, 1, 7);
    let mut engine = engine_over(dir.path(), &topic, &group, "earliest", &mock).await;
    archive_only(&mut engine, &id, &[(0, 0..10), (1, 0..7)]).await;
}

/// #727: a topic is recreated while the engine is down, its group's offset goes
/// with it, and the ledger's rows have no topic id. The new log is far shorter
/// than the ledger's position. Under `latest` the engine must not start at the
/// new log's end, and a range whose upload fails must be read again.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_restart_with_a_ledger_past_the_end_of_the_log_skips_nothing() {
    for reset in ["latest", "earliest"] {
        let topic = fresh_topic_name("ledger_past");
        let _topic = create_topic_of(&topic, 1).await;
        fill(&topic, &[50]);
        let id = id_of(&topic).await;
        let group = unique_group("ledger-past");
        let dir = tempfile::tempdir().unwrap();
        let mock = std::sync::Arc::new(vtop_upload::MockBackend::new());
        let engine = engine_over(dir.path(), &topic, &group, reset, &mock).await;
        let (store, end) = (&*engine.store, 4_999_999);
        ledger_batch(store, "of-the-old-topic", &topic, &group, (0, end), true).await;
        drop(engine);

        let mut engine = engine_over(dir.path(), &topic, &group, reset, &mock).await;
        let throttled = vtop_upload::MockBackend::new().with_throttled_manifest_puts(1);
        let throttled = std::sync::Arc::new(throttled);
        let (start, end, _) = fail_first_window(&mut engine, &throttled).await;
        assert_eq!((start, end), (0, 9), "{reset}");
        archive_all_of(&mut engine, &id, &[50]).await;
        fill(&topic, &[10]);
        archive_all_of(&mut engine, &id, &[60]).await;
        let archived = archived_of(&engine, &id).await;
        assert!(
            archived[&0].values().all(|n| *n == 1),
            "{reset}: {archived:?}"
        );
        assert_eq!(group_offset(&topic, &group), 60, "{reset}: committed");
    }
}

/// #727: the engine dies while a recreated topic is only partly read again,
/// with a low window failed and higher ones of the same partition archived.
/// The restart must not go on above the ones that are not: also when the
/// topic was deleted and recreated once more in the meantime.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_restart_while_a_recreated_topic_is_read_again_skips_nothing() {
    for once_more in [false, true] {
        let topic = fresh_topic_name("recreated_twice");
        let old = create_topic_of(&topic, 2).await;
        fill(&topic, &[20, 20]);
        let old_id = id_of(&topic).await;
        let group = unique_group("recreated-twice");
        let dir = tempfile::tempdir().unwrap();
        let mock = std::sync::Arc::new(vtop_upload::MockBackend::new());
        let mut engine = engine_over(dir.path(), &topic, &group, "earliest", &mock).await;
        archive_all_of(&mut engine, &old_id, &[20, 20]).await;

        let new = recreate_topic(&topic, old, &[60, 60]).await;
        let new_id = id_of(&topic).await;
        // Every third manifest is refused from here on, so windows settle
        // out of order, until a part of the new topic is archived.
        let flaky = std::sync::Arc::new(vtop_upload::MockBackend::new());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(150);
        let mut passes = 0;
        loop {
            engine.backend = if passes % 3 == 0 {
                std::sync::Arc::new(vtop_upload::MockBackend::new().with_throttled_manifest_puts(1))
            } else {
                flaky.clone()
            };
            passes += 1;
            if let Err(e) = engine.process_once(SOURCE).await {
                eprintln!("a pass failed: {e}");
            }
            let archived = archived_of(&engine, &new_id).await;
            if archived.values().map(|p| p.len()).sum::<usize>() >= 20 {
                assert!(
                    archived.values().map(|p| p.len()).sum::<usize>() < 120,
                    "precondition: only a part of the new topic is archived"
                );
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "nothing of the new topic (id {new_id}) is read from its beginning; archived \
                 are {:?}",
                all_archived(&engine).await
            );
        }
        // Dropped as it stands: nothing is flushed or handed over.
        drop(engine);

        let (records, id, _last) = if once_more {
            let last = recreate_topic(&topic, new, &[70, 15]).await;
            (vec![70, 15], id_of(&topic).await, last)
        } else {
            (vec![60, 60], new_id, new)
        };
        let mut engine = engine_over(dir.path(), &topic, &group, "earliest", &mock).await;
        archive_all_of(&mut engine, &id, &records).await;
    }
}

// ---- #624: VERIFIED rows the running engine settles without a restart ------

/// The group's committed offset for partition 0 of `topic`, or `None` while
/// it has none.
fn group_offset_if_any(topic: &str, group: &str) -> Option<i64> {
    use rdkafka::consumer::{BaseConsumer, Consumer};
    use rdkafka::topic_partition_list::TopicPartitionList;

    let probe: BaseConsumer = build_client_config(&kafka_cfg(&bootstrap(), group))
        .unwrap()
        .create()
        .unwrap();
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition(topic, 0);
    // A broker that has just started may not have a group coordinator yet
    // (its offsets topic is still being created): ask again rather than fail
    // a test about the engine on the broker's warm-up.
    let mut attempts = 0;
    let committed = loop {
        match probe.committed_offsets(tpl.clone(), std::time::Duration::from_secs(10)) {
            Ok(committed) => break committed,
            Err(e) if attempts < 10 => {
                attempts += 1;
                eprintln!("reading the group's committed offset: {e}; retrying");
                std::thread::sleep(std::time::Duration::from_secs(1));
            }
            Err(e) => panic!("read the group's committed offset: {e}"),
        }
    };
    match committed.find_partition(topic, 0).map(|e| e.offset()) {
        Some(rdkafka::Offset::Offset(at)) => Some(at),
        _ => None,
    }
}

/// Every group offset seen, in order: the test fails if one is lower than
/// the one before it.
#[derive(Default)]
struct OffsetWatch(Vec<i64>);

impl OffsetWatch {
    fn look(&mut self, topic: &str, group: &str) {
        if let Some(at) = group_offset_if_any(topic, group) {
            if let Some(&last) = self.0.last() {
                assert!(
                    at >= last,
                    "the group's committed offset moved BACKWARDS: {:?} then {at}",
                    self.0
                );
            }
            self.0.push(at);
        }
    }
}

/// The Kafka adapter, but its next `failures` source commits fail - a group
/// coordinator that is unavailable, say - and `then` happens after the first
/// read pass that returns records.
struct FailingCommits {
    inner: Box<dyn vtop_adapters::SourceAdapter>,
    failures: usize,
    then: Then,
    /// Read passes, from that first one on.
    passes: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

enum Then {
    GoOn,
    /// The topic's log loses every record below the offset, as retention
    /// would delete them.
    LoseBelow(String, i64),
    /// No later pass delivers anything.
    Silence,
}

const SOURCE: vtop_core::types::SourceType = vtop_core::types::SourceType::Kafka;

/// Have `then` happen once `engine` has read records; the count of its read
/// passes from that one on.
fn after_the_first_read(
    engine: &mut vtop_cli::Engine,
    then: Then,
) -> std::sync::Arc<std::sync::atomic::AtomicUsize> {
    let passes = std::sync::Arc::<std::sync::atomic::AtomicUsize>::default();
    let inner = engine.adapters.remove(&SOURCE).unwrap();
    let adapter = FailingCommits {
        inner,
        failures: 0,
        then,
        passes: passes.clone(),
    };
    engine.adapters.insert(SOURCE, Box::new(adapter));
    passes
}

/// Passes of at most ten records until `enough` says so: the offsets read, and
/// how many records the reports count as lost to retention.
async fn read_ten_at_a_time(
    adapter: &mut KafkaSource,
    topic: &str,
    enough: impl Fn(&[(i64, i64)], u64) -> bool,
) -> (Vec<(i64, i64)>, u64) {
    capture_adapter_warnings();
    let sources = [kafka_source(topic)];
    let wait = std::time::Duration::from_millis(500);
    let (mut read, mut lost) = (Vec::new(), 0);
    for _ in 0..60 {
        let report = match adapter
            .read_all_batch_candidates(&sources, 10, 1 << 20, wait)
            .await
        {
            Ok(report) => report,
            Err(e) => {
                eprintln!("read pass failed (the engine retries it): {e}");
                continue;
            }
        };
        lost += report.retention_lost.iter().map(|l| l.records).sum::<u64>();
        for result in report.outcomes[0].result.as_ref().expect("read") {
            if let (
                ProgressMarker::Kafka { start_offset, .. },
                ProgressMarker::Kafka { end_offset, .. },
            ) = (&result.progress_start, &result.progress_end)
            {
                read.push((*start_offset, *end_offset));
            }
        }
        if enough(&read, lost) {
            return (read, lost);
        }
    }
    panic!("60 passes read {read:?} and count {lost} lost records");
}

/// Audit K5: the engine has read ten of a hundred records when retention
/// removes the first fifty, and it looks for that once a minute. The next read
/// goes on at offset 50, and the look after it finds nothing: forty records
/// were gone without a word. Under `latest` the client went on at the END of
/// the log, and skipped the fifty that were left as well.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn records_removed_between_two_looks_are_counted_and_the_rest_is_read() {
    for reset in ["earliest", "latest"] {
        let (topic, _cleanup) = fresh_topic("between_looks", 0).await;
        let mut cfg = kafka_cfg(&bootstrap(), &unique_group("between-looks"));
        cfg.auto_offset_reset = reset.into();
        let mut adapter = KafkaSource::new(cfg, TelemetryFormat::Cef).unwrap();
        // Empty passes, so that the partition has a start under latest too.
        for _ in 0..8 {
            read_pass(&mut adapter, &[kafka_source(&topic)]).await;
        }
        produce(&topic, 100);
        let ten = |read: &[(i64, i64)], _| read.last().is_some_and(|last| last.1 >= 9);
        let (read, lost) = read_ten_at_a_time(&mut adapter, &topic, ten).await;
        assert_eq!((read[0].0, lost), (0, 0), "{reset}: {read:?}");
        let next = read.last().unwrap().1 + 1;
        assert!(next < 50, "{reset}: precondition: {read:?}");

        delete_below(&topic, 50).await;
        let all =
            |read: &[(i64, i64)], lost| lost > 0 && read.last().is_some_and(|last| last.1 == 99);
        let (read, lost) = read_ten_at_a_time(&mut adapter, &topic, all).await;
        assert_eq!(read[0].0, 50, "{reset}: {read:?}");
        assert_eq!(i64::try_from(lost).unwrap(), 50 - next, "{reset}");
    }
}

/// Audit K12: a transaction ends with a marker, which takes an offset and is
/// never handed to the engine. The topic goes idle and retention removes it
/// all: the engine then stood one offset below the start of the log, and that
/// was counted as a lost record, which pages.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn the_marker_of_a_transaction_is_not_a_lost_record() {
    use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
    let (topic, _cleanup) = fresh_topic("marker", 0).await;
    let mut client = build_client_config(&kafka_cfg(&bootstrap(), "vtop-it-producer")).unwrap();
    client.set("transactional.id", &topic);
    let producer: BaseProducer = client.create().expect("producer");
    let limit = std::time::Duration::from_secs(30);
    producer.init_transactions(limit).expect("transactions");
    producer.begin_transaction().unwrap();
    for _ in 0..10 {
        producer
            .send(BaseRecord::<(), str>::to(&topic).payload("CEF:0|VTOP|IT|1.0|1|Marker|3|"))
            .expect("enqueue produce");
    }
    producer.commit_transaction(limit).expect("commit");

    let cfg = kafka_cfg(&bootstrap(), &unique_group("marker"));
    let mut adapter = KafkaSource::new(cfg, TelemetryFormat::Cef).unwrap();
    let ten = |read: &[(i64, i64)], _| read.last().is_some_and(|last| last.1 >= 9);
    read_ten_at_a_time(&mut adapter, &topic, ten).await;
    // The marker follows the records, and comes with a later pass: the
    // partition was paused when the pass was full.
    for _ in 0..16 {
        read_pass(&mut adapter, &[kafka_source(&topic)]).await;
    }
    delete_below(&topic, 11).await;
    produce(&topic, 3);
    let more = |read: &[(i64, i64)], _| !read.is_empty();
    let (read, lost) = read_ten_at_a_time(&mut adapter, &topic, more).await;
    assert_eq!((read[0].0, lost), (11, 0), "{read:?}");
}

/// Audit K7: a producer begins a transaction and hangs. Nothing behind its
/// first record is given to the engine, whoever wrote it, and the broker names
/// that offset as the end of the log: `process-once` said there was nothing
/// left, and `run` said nothing. Both name the partition now, and when the
/// transaction ends everything is read.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_transaction_that_stays_open_is_named_and_what_is_behind_it_read_later() {
    use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
    let (topic, _cleanup) = fresh_topic("open_transaction", 3).await;
    let cfg = kafka_cfg(&bootstrap(), &unique_group("open-transaction"));
    let mut adapter = KafkaSource::new(cfg, TelemetryFormat::Cef).unwrap();
    adapter.look_for_open_transactions_every(std::time::Duration::from_secs(1));
    let to = |last: i64| move |read: &[(i64, i64)], _| read.last().is_some_and(|r| r.1 >= last);
    read_ten_at_a_time(&mut adapter, &topic, to(2)).await;
    let none = || (Vec::<String>::new(), Vec::<String>::new());
    assert_eq!(adapter.transactions_open(), none());

    let mut client = build_client_config(&kafka_cfg(&bootstrap(), "vtop-it-producer")).unwrap();
    client.set("transactional.id", &topic);
    let hanging: BaseProducer = client.create().expect("producer");
    let limit = std::time::Duration::from_secs(30);
    hanging.init_transactions(limit).expect("transactions");
    hanging.begin_transaction().unwrap();
    let record = BaseRecord::<(), str>::to(&topic).payload("CEF:0|VTOP|IT|1.0|1|Open|3|");
    hanging.send(record).expect("enqueue produce");
    hanging.flush(limit).expect("flush");
    produce(&topic, 5);

    let counted = || {
        let mx = vtop_core::telemetry::init().unwrap();
        let events = &mx.kafka_partition_events_total;
        events.with_label_values(&["open_transaction"]).get()
    };
    let before = counted();
    for pass in 0.. {
        let read = read_pass(&mut adapter, &[kafka_source(&topic)]).await;
        assert_eq!(read, [0], "a record of an open transaction, or behind it");
        if counted() > before {
            break;
        }
        assert!(pass < 60, "the partition is not named");
    }
    let named = (vec![format!("{topic}[0]")], vec![]);
    assert_eq!(adapter.transactions_open(), named);

    hanging.commit_transaction(limit).expect("commit");
    let (read, lost) = read_ten_at_a_time(&mut adapter, &topic, to(8)).await;
    assert_eq!((read[0].0, lost), (3, 0), "{read:?}");
    assert_eq!(adapter.transactions_open(), none());
}

/// Delete the records of partition 0 of `topic` below `offset`.
async fn delete_below(topic: &str, offset: i64) {
    use rdkafka::admin::{AdminClient, AdminOptions};
    use rdkafka::{Offset, TopicPartitionList};
    let admin: AdminClient<_> = build_client_config(&kafka_cfg(&bootstrap(), "vtop-it-admin"))
        .unwrap()
        .create()
        .expect("admin client");
    let mut below = TopicPartitionList::new();
    below
        .add_partition_offset(topic, 0, Offset::Offset(offset))
        .unwrap();
    admin
        .delete_records(&below, &AdminOptions::new())
        .await
        .expect("delete_records");
}

#[async_trait::async_trait]
impl vtop_adapters::SourceAdapter for FailingCommits {
    async fn discover_sources(
        &self,
    ) -> Result<Vec<vtop_adapters::DiscoveredSource>, vtop_core::errors::VtopError> {
        self.inner.discover_sources().await
    }
    async fn read_batch_candidates(
        &mut self,
        source: &vtop_adapters::DiscoveredSource,
        max_records: usize,
        max_bytes: usize,
        max_wait: std::time::Duration,
    ) -> Result<Vec<vtop_adapters::ReadResult>, vtop_core::errors::VtopError> {
        self.inner
            .read_batch_candidates(source, max_records, max_bytes, max_wait)
            .await
    }
    async fn read_all_batch_candidates(
        &mut self,
        sources: &[vtop_adapters::DiscoveredSource],
        max_records: usize,
        max_bytes: usize,
        max_wait: std::time::Duration,
    ) -> Result<AdapterReadReport, vtop_core::errors::VtopError> {
        use std::sync::atomic::Ordering;
        let begun = self.passes.load(Ordering::SeqCst) > 0;
        if begun {
            self.passes.fetch_add(1, Ordering::SeqCst);
        }
        if begun && matches!(self.then, Then::Silence) {
            let outcomes = (0..sources.len()).map(|source_index| SourceReadOutcome {
                source_index,
                result: Ok(Vec::new()),
            });
            return Ok(AdapterReadReport {
                outcomes: outcomes.collect(),
                productive_ms: 0,
                empty_ms: 0,
                failed_ms: 0,
                retention_lost: Vec::new(),
            });
        }
        let report = self
            .inner
            .read_all_batch_candidates(sources, max_records, max_bytes, max_wait)
            .await?;
        let read = |o: &SourceReadOutcome| {
            let reads = o.result.as_ref();
            reads.is_ok_and(|reads| reads.iter().any(|r| !r.is_empty()))
        };
        if !begun && report.outcomes.iter().any(read) {
            self.passes.store(1, Ordering::SeqCst);
            if let Then::LoseBelow(topic, offset) = &self.then {
                delete_below(topic, *offset).await;
            }
        }
        Ok(report)
    }
    async fn commit_progress(
        &mut self,
        marker: &ProgressMarker,
    ) -> Result<(), vtop_core::errors::VtopError> {
        if self.failures > 0 {
            self.failures -= 1;
            return Err(vtop_core::errors::VtopError::Source(
                "kafka commit: coordinator not available".into(),
            ));
        }
        self.inner.commit_progress(marker).await
    }
    async fn replay_from_marker(
        &mut self,
        marker: &ProgressMarker,
    ) -> Result<(), vtop_core::errors::VtopError> {
        self.inner.replay_from_marker(marker).await
    }
    async fn replay_from_markers(
        &mut self,
        markers: &[ProgressMarker],
    ) -> Vec<Result<(), vtop_core::errors::VtopError>> {
        self.inner.replay_from_markers(markers).await
    }
    fn read_position(&self, marker: &ProgressMarker) -> Option<i128> {
        self.inner.read_position(marker)
    }
    fn committed_through(&self, marker: &ProgressMarker) -> Option<i128> {
        self.inner.committed_through(marker)
    }
    fn source_replaced(&self, marker: &ProgressMarker) -> bool {
        self.inner.source_replaced(marker)
    }
    fn source_type(&self) -> vtop_core::types::SourceType {
        self.inner.source_type()
    }
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self.inner.as_any_mut()
    }
}

/// #624: a batch whose Kafka commit failed after VERIFIED stayed VERIFIED for
/// as long as the engine ran; the next restart committed it, after later
/// batches had committed past it. Now a later pass retries it: superseded by
/// then, it is recorded SOURCE_COMMITTED without being sent, and the group's
/// offset never moves backwards.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_failed_kafka_commit_is_retried_by_a_later_pass_and_never_moves_the_group_back() {
    use vtop_core::state_machine::BatchState;
    use vtop_core::types::SourceType;

    let (topic, _cleanup) = fresh_topic("commit_retry", 20).await;
    let group = unique_group("commit-retry");
    let dir = tempfile::tempdir().unwrap();
    let db = format!("sqlite://{}", dir.path().join("state.db").display());
    let mut engine = engine_on(&db, &dir.path().join("work"), &topic, &group).await;
    engine.recover().await.expect("recovery");
    let inner = engine.adapters.remove(&SourceType::Kafka).unwrap();
    engine.adapters.insert(
        SourceType::Kafka,
        Box::new(FailingCommits {
            inner,
            failures: 1,
            then: Then::GoOn,
            passes: Default::default(),
        }),
    );
    let mut watch = OffsetWatch::default();

    // The first batch verifies, and its commit fails.
    let mut stuck = None;
    for _ in 0..15 {
        let outcomes = engine
            .process_once(SourceType::Kafka)
            .await
            .expect("a pass");
        watch.look(&topic, &group);
        if let Some(o) = outcomes.into_iter().find(|o| !o.committed) {
            stuck = Some(o.batch_id);
            break;
        }
    }
    let stuck = stuck.expect("a batch whose commit failed");
    assert_eq!(
        engine.store.get_batch(&stuck).await.unwrap().unwrap().state,
        BatchState::Verified
    );
    assert_eq!(
        group_offset_if_any(&topic, &group),
        None,
        "nothing committed yet"
    );

    // More records arrive; a later batch commits past the stuck one, and the
    // pass retries the stuck one.
    produce(&topic, 10);
    for _ in 0..15 {
        engine
            .process_once(SourceType::Kafka)
            .await
            .expect("a pass");
        watch.look(&topic, &group);
        if engine.store.get_batch(&stuck).await.unwrap().unwrap().state
            == BatchState::SourceCommitted
        {
            break;
        }
    }
    assert_eq!(
        engine.store.get_batch(&stuck).await.unwrap().unwrap().state,
        BatchState::SourceCommitted,
        "the batch whose commit failed is committed without a restart"
    );
    assert_eq!(
        watch.0.last(),
        Some(&30),
        "the group's offset ends after the last record, never back at 20: {:?}",
        watch.0
    );
}

/// #624: recovery holds a VERIFIED range back while a lower range of its
/// partition is read again, and nothing in the running loop looked at it
/// again: it stayed VERIFIED until the next restart. Now the pass whose
/// re-read commits past it settles it - SOURCE_COMMITTED, not sent to Kafka,
/// and the group's offset never moves backwards.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_held_back_kafka_range_is_settled_without_a_restart_and_never_moves_the_group_back() {
    use vtop_core::manifest::ManifestBuilder;
    use vtop_core::state_machine::BatchState;
    use vtop_core::types::{CompressionType, SourceType};
    use vtop_state::StateStore;

    let (topic, _cleanup) = fresh_topic("held_back", 40).await;
    let group = unique_group("held-back");
    let dir = tempfile::tempdir().unwrap();
    let work = dir.path().join("work");
    std::fs::create_dir_all(&work).unwrap();
    let db = format!("sqlite://{}", dir.path().join("state.db").display());

    // [0, 9] was handed back for replay; [10, 19] is VERIFIED, with an object
    // and a manifest the re-check will find intact.
    let marker = kafka_marker(&topic, &group, 10, 19);
    let object_uri = "s3://telemetry-data/x/b-10-19.raw.gz";
    let manifest_uri = "s3://telemetry-data/x/b-10-19.manifest.json";
    let object_bytes = b"archived-bytes";
    let object_digest = vtop_core::checksum::sha256_bytes(object_bytes);
    let manifest = ManifestBuilder {
        batch_id: "b-10-19".into(),
        tenant: "default".into(),
        source_type: SourceType::Kafka,
        source_name: topic.clone(),
        format: TelemetryFormat::Raw,
        compression: CompressionType::None,
        record_count: 10,
        first_timestamp: None,
        last_timestamp: None,
        source_progress: marker.clone(),
        object_uri: object_uri.into(),
        object_size: object_bytes.len() as u64,
        object_checksum_algorithm: "sha256".into(),
        object_checksum: object_digest.clone(),
        manifest_uri: manifest_uri.into(),
        path_template: "test".into(),
        resolved_prefix: "x".into(),
        upload_backend: "mock".into(),
        created_at: chrono::Utc::now().to_rfc3339(),
    }
    .build()
    .unwrap();
    let manifest_path = manifest.write_to_file(&work).unwrap();
    {
        let store = vtop_state::SqliteStateStore::connect(&db).await.unwrap();
        ledger_batch(&store, "b-0-9", &topic, &group, (0, 9), false).await;
        let now = chrono::Utc::now().to_rfc3339();
        store
            .save_batch_state(&vtop_state::BatchRecord {
                resume: None,
                batch_id: "b-10-19".into(),
                tenant: "default".into(),
                source_type: SourceType::Kafka,
                source_name: topic.clone(),
                format: TelemetryFormat::Raw,
                state: BatchState::Batching,
                progress_start: kafka_marker(&topic, &group, 10, 10),
                progress_end: marker,
                object_uri: Some(object_uri.into()),
                manifest_uri: Some(manifest_uri.into()),
                object_sha256: Some(object_digest.clone()),
                manifest_sha256: Some(manifest.manifest.sha256.clone()),
                manifest_version_id: None,
                object_size_bytes: Some(object_bytes.len() as i64),
                verification_class: None,
                sealed_at: None,
                record_count: Some(10),
                error_message: None,
                owner: None,
                lease_expires_at: None,
                created_at: now.clone(),
                updated_at: now,
            })
            .await
            .unwrap();
        for st in [
            BatchState::Sealed,
            BatchState::Compressed,
            BatchState::Checksummed,
            BatchState::ObjectUploaded,
            BatchState::ManifestUploaded,
            BatchState::Verified,
        ] {
            store
                .update_batch_state("b-10-19", st, &vtop_state::BatchPatch::default())
                .await
                .unwrap();
        }
    }

    let mut engine = engine_on(&db, &work, &topic, &group).await;
    let staged = dir.path().join("staged-object");
    std::fs::write(&staged, object_bytes).unwrap();
    engine
        .backend
        .put_object(
            &staged,
            object_uri,
            Some(vtop_upload::ObjectChecksum::new("sha256", &object_digest)),
        )
        .await
        .unwrap();
    engine
        .backend
        .put_manifest(
            &manifest_path,
            manifest_uri,
            Some(vtop_upload::ObjectChecksum::new(
                "sha256",
                &manifest.manifest.sha256,
            )),
        )
        .await
        .unwrap();
    let summary = engine.recover().await.expect("recovery");
    assert_eq!(
        (summary.committed, summary.still_pending),
        (0, 1),
        "the VERIFIED range is held back above the range being re-read: {summary:?}"
    );
    let mut watch = OffsetWatch::default();
    watch.look(&topic, &group);

    for _ in 0..15 {
        engine
            .process_once(SourceType::Kafka)
            .await
            .expect("a read pass");
        watch.look(&topic, &group);
        if engine
            .store
            .get_batch("b-10-19")
            .await
            .unwrap()
            .unwrap()
            .state
            == BatchState::SourceCommitted
        {
            break;
        }
    }
    assert_eq!(
        engine
            .store
            .get_batch("b-10-19")
            .await
            .unwrap()
            .unwrap()
            .state,
        BatchState::SourceCommitted,
        "the held-back range is settled without a restart"
    );
    // The held range is now rebuilt as first cut (its re-read stops at 19), so
    // it settles as soon as the re-read has committed through 20, before the
    // rest of the partition is read. Read on: every later commit must still
    // only move the group forward (`OffsetWatch::look` asserts it at each
    // look), up to the end of the partition.
    for _ in 0..15 {
        if watch.0.last() == Some(&40) {
            break;
        }
        engine
            .process_once(SourceType::Kafka)
            .await
            .expect("a read pass");
        watch.look(&topic, &group);
    }
    assert_eq!(
        watch.0.last(),
        Some(&40),
        "the group's offset ends after the last record, never back at 20: {:?}",
        watch.0
    );
}

/// #626: two engines sharing one ledger and one store, reading one Kafka
/// partition as one group. Engine A uploads a range's object and fails
/// before VERIFIED (its manifest put is throttled), so the range is not
/// committed. Engine B reads the same range and finds A's object: a Kafka
/// topic-partition is one unit wherever it is read, so the derived key does
/// not name the engine, and B reuses the object instead of writing a second
/// one or overwriting it.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn an_engine_sharing_the_ledger_reuses_the_object_another_left_for_a_kafka_range() {
    use std::sync::Arc;
    use vtop_core::state_machine::BatchState;
    use vtop_upload::{MockBackend, UploadBackend};

    let (topic, _cleanup) = fresh_topic("shared_ledger", 5).await;
    let group = unique_group("shared-ledger");
    let dir = tempfile::tempdir().unwrap();
    let db = format!("sqlite://{}", dir.path().join("shared.db").display());
    let backend = Arc::new(MockBackend::new().with_throttled_manifest_puts(1));
    let named = |name: &str, work: &str| {
        let backend = backend.clone();
        let (db, topic, group) = (db.clone(), topic.clone(), group.clone());
        let work = dir.path().join(work);
        let name = name.to_owned();
        async move {
            let mut cfg =
                vtop_cli::testkit::file_config(work.to_str().unwrap(), &db, vec![], "mock");
            cfg.engine.name = name;
            // No time fields: B seals after A, and a run that crossed an hour
            // between them would see two partitions and so two keys.
            cfg.partitioning.template = "tenant={tenant}/source={source}/format={format}/".into();
            cfg.sources.file = None;
            let mut kafka = kafka_cfg(&bootstrap(), &group);
            kafka.topic_include_regex = format!("^{topic}$");
            cfg.sources.kafka = Some(kafka);
            cfg.batching.source_poll_wait_ms = 2_000;
            let mut engine =
                vtop_cli::Engine::new(cfg, vtop_core::config::StreamsConfig { streams: vec![] })
                    .await
                    .expect("engine starts");
            engine.backend = backend as Arc<dyn UploadBackend>;
            engine
        }
    };

    // Engine A: read until a batch is attempted; its manifest put fails.
    let mut a = named("kafka-a", "work-a").await;
    let mut failed = None;
    for _ in 0..15 {
        let out = through_warm_up!(
            "engine A's pass",
            a.process_once(vtop_core::types::SourceType::Kafka).await
        );
        if let Some(o) = out.into_iter().next() {
            failed = Some(o);
            break;
        }
    }
    let failed = failed.expect("engine A attempted a batch");
    assert!(
        !failed.committed,
        "A's manifest put was throttled: {failed:?}"
    );
    let a_row = a.store.get_batch(&failed.batch_id).await.unwrap().unwrap();
    let a_object = a_row.object_uri.clone().expect("A uploaded the object");
    let a_range = (a_row.progress_start.clone(), a_row.progress_end.clone());
    drop(a);

    // Engine B, same ledger and store, another name: reads the same range.
    let mut b = named("kafka-b", "work-b").await;
    read_until_a_new_commit(&mut b).await;
    let b_row = b
        .store
        .list_batches()
        .await
        .unwrap()
        .into_iter()
        .find(|r| r.state == BatchState::SourceCommitted)
        .expect("B committed a batch");
    let start = |m: &ProgressMarker| match m {
        ProgressMarker::Kafka { start_offset, .. } => *start_offset,
        other => panic!("{other:?}"),
    };
    let end = |m: &ProgressMarker| match m {
        ProgressMarker::Kafka { end_offset, .. } => *end_offset,
        other => panic!("{other:?}"),
    };
    assert_eq!(
        (start(&b_row.progress_start), end(&b_row.progress_end)),
        (start(&a_range.0), end(&a_range.1)),
        "both engines read the whole topic in one batch"
    );
    assert_eq!(
        b_row.object_uri.as_deref(),
        Some(a_object.as_str()),
        "B reused the object A left for the same range"
    );
    assert!(
        backend
            .get_object_pinned(&a_object, "v2", 1 << 20)
            .await
            .is_err(),
        "nothing was put twice under {a_object}"
    );
}

// ---- #626: a Kafka replay rebuilds the window as first cut ------------------

/// Append `records` more records to `topic`, at the offsets after its last.
fn produce_more(topic: &str, records: usize) {
    use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
    let producer: BaseProducer = build_client_config(&kafka_cfg(&bootstrap(), "vtop-it-producer"))
        .unwrap()
        .create()
        .expect("producer");
    for i in 0..records {
        let payload = format!("CEF:0|VTOP|IT|1.0|more{i}|Grown|3|src=10.0.1.{i}");
        producer
            .send(BaseRecord::<(), str>::to(topic).payload(&payload))
            .expect("enqueue produce");
    }
    producer
        .flush(std::time::Duration::from_secs(10))
        .expect("flush produce");
}

/// The committed Kafka ranges of `engine` as `(start, end, object)`.
async fn committed_kafka(engine: &vtop_cli::Engine) -> Vec<(i64, i64, String)> {
    use vtop_core::state_machine::BatchState;
    let mut out: Vec<_> = engine
        .store
        .list_batches()
        .await
        .unwrap()
        .into_iter()
        .filter(|b| b.state == BatchState::SourceCommitted)
        .map(|b| match (&b.progress_start, &b.progress_end) {
            (
                ProgressMarker::Kafka { start_offset, .. },
                ProgressMarker::Kafka { end_offset, .. },
            ) => (*start_offset, *end_offset, b.object_uri.clone().unwrap()),
            other => panic!("Kafka markers: {other:?}"),
        })
        .collect();
    out.sort();
    out
}

/// Fail the first window of `engine` after its object lands (the manifest
/// put is throttled); its range and its object.
async fn fail_first_window(
    engine: &mut vtop_cli::Engine,
    mock: &std::sync::Arc<vtop_upload::MockBackend>,
) -> (i64, i64, String) {
    use vtop_core::state_machine::BatchState;
    engine.backend = mock.clone();
    for _ in 0..15 {
        let out = through_warm_up!(
            "a read pass",
            engine
                .process_once(vtop_core::types::SourceType::Kafka)
                .await
        );
        if let Some(failed) = out.iter().find(|o| o.final_state == BatchState::Failed) {
            let row = engine
                .store
                .get_batch(&failed.batch_id)
                .await
                .unwrap()
                .unwrap();
            let (
                ProgressMarker::Kafka { start_offset, .. },
                ProgressMarker::Kafka { end_offset, .. },
            ) = (&row.progress_start, &row.progress_end)
            else {
                panic!("Kafka markers");
            };
            return (*start_offset, *end_offset, row.object_uri.unwrap());
        }
    }
    panic!("no window failed in 15 passes");
}

/// Run passes until the committed ranges reach `last` (inclusive).
async fn commit_through(engine: &mut vtop_cli::Engine, last: i64) -> Vec<(i64, i64, String)> {
    for _ in 0..20 {
        through_warm_up!(
            "a read pass",
            engine
                .process_once(vtop_core::types::SourceType::Kafka)
                .await
        );
        let committed = committed_kafka(engine).await;
        if committed.last().is_some_and(|(_, end, _)| *end >= last) {
            return committed;
        }
    }
    panic!(
        "the engine did not commit through offset {last} in 20 passes: {:?}",
        committed_kafka(engine).await
    );
}

/// #626 PR 3, against a live broker: the first window `[0, 19]` fails after
/// its object lands, and the partition grows by ten records before the
/// replay. The re-read stops at offset 19 (the window's recorded end), so it
/// rebuilds the bytes the failed attempt uploaded and reuses that object; the
/// new offsets are the next batch. Before, the replay read `[0, 29]`, named
/// another object and left the first as an orphan.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_replay_over_a_grown_partition_resolves_to_the_archived_object() {
    let (topic, _cleanup) = fresh_topic("grown_replay", 20).await;
    let dir = tempfile::tempdir().unwrap();
    let db = format!("sqlite://{}", dir.path().join("state.db").display());
    let group = unique_group("grown-replay");
    let mut engine = engine_on(&db, dir.path(), &topic, &group).await;
    let mock = std::sync::Arc::new(vtop_upload::MockBackend::new().with_throttled_manifest_puts(1));
    let (start, end, orphan) = fail_first_window(&mut engine, &mock).await;
    assert_eq!((start, end), (0, 19), "the first window is the whole topic");

    produce_more(&topic, 10);
    let committed = commit_through(&mut engine, 29).await;
    assert_eq!(committed[0].0, 0, "{committed:?}");
    assert_eq!(committed[0].1, 19, "rebuilt as first cut: {committed:?}");
    assert_eq!(
        committed[0].2, orphan,
        "and resolved to the object the failed attempt left"
    );
    assert_eq!(mock.version_count(&orphan), 1, "which was not put again");
    assert_eq!(
        committed[1].0, 20,
        "the new records are the next batch: {committed:?}"
    );
}

/// #626 PR 3, against a live broker: the first window `[0, 19]` fails after
/// its object lands, and the log start then moves past the range (records
/// deleted below offset 25, as retention would). The range cannot be rebuilt:
/// the bound is refused and counted, the re-read goes on from where the log
/// starts, a new object is written, and the failed attempt's object is left
/// untouched.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_replay_whose_range_the_log_no_longer_holds_is_refused_and_read_on() {
    use rdkafka::admin::{AdminClient, AdminOptions};
    use rdkafka::{Offset, TopicPartitionList};
    let (topic, _cleanup) = fresh_topic("gone_replay", 20).await;
    let dir = tempfile::tempdir().unwrap();
    let db = format!("sqlite://{}", dir.path().join("state.db").display());
    let group = unique_group("gone-replay");
    let mut engine = engine_on(&db, dir.path(), &topic, &group).await;
    let mock = std::sync::Arc::new(vtop_upload::MockBackend::new().with_throttled_manifest_puts(1));
    let (_, end, orphan) = fail_first_window(&mut engine, &mock).await;
    assert_eq!(end, 19);

    produce_more(&topic, 10);
    let admin: AdminClient<_> = build_client_config(&kafka_cfg(&bootstrap(), "vtop-it-admin"))
        .unwrap()
        .create()
        .expect("admin client");
    let mut below = TopicPartitionList::new();
    below
        .add_partition_offset(&topic, 0, Offset::Offset(25))
        .unwrap();
    admin
        .delete_records(&below, &AdminOptions::new())
        .await
        .expect("delete_records");
    let refused = || {
        vtop_core::telemetry::init()
            .unwrap()
            .replay_rebuilds_total
            .with_label_values(&["default", "kafka", "raw", "refused"])
            .get()
    };
    let before = refused();
    let committed = commit_through(&mut engine, 29).await;
    let after_deletion: Vec<_> = committed.iter().filter(|(s, _, _)| *s >= 25).collect();
    assert_eq!(
        after_deletion.first().map(|(s, _, _)| *s),
        Some(25),
        "{committed:?}"
    );
    assert!(
        committed.iter().all(|(_, _, uri)| *uri != orphan),
        "the range was not rebuilt, so no committed batch names the orphan: {committed:?}"
    );
    assert_eq!(mock.version_count(&orphan), 1, "the orphan is untouched");
    assert!(refused() > before, "the bound is counted refused");
}

/// Review of #626 PR 3, against a live broker: a rebuild that takes two
/// passes (the limits were lowered to ten records) has read `[0, 9]` of the
/// failed window `[0, 19]` when the log loses the rest of the range (records
/// deleted below offset 20, as retention would), and nothing new is produced.
/// The partition then delivers nothing, so only its low watermark can tell
/// the window will never be complete. The bound is refused and counted, the
/// half already read is no longer held, and it is archived on its own.
/// Before, it was held as rebuilding for as long as the partition stayed
/// idle.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_rebuild_whose_remaining_range_expires_on_an_idle_partition_is_refused() {
    let (topic, _cleanup) = fresh_topic("expired_rebuild", 20).await;
    let dir = tempfile::tempdir().unwrap();
    let db = format!("sqlite://{}", dir.path().join("state.db").display());
    let group = unique_group("expired-rebuild");
    let mut engine = engine_on(&db, dir.path(), &topic, &group).await;
    let mock = std::sync::Arc::new(vtop_upload::MockBackend::new().with_throttled_manifest_puts(1));
    let (_, end, orphan) = fail_first_window(&mut engine, &mock).await;
    assert_eq!(end, 19);

    engine.config.batching.max_records = 10;
    let passes = after_the_first_read(&mut engine, Then::LoseBelow(topic.clone(), 20));
    let refused = || {
        vtop_core::telemetry::init()
            .unwrap()
            .replay_rebuilds_total
            .with_label_values(&["default", "kafka", "raw", "refused"])
            .get()
    };
    let before = refused();
    // The first pass reads half the window, the log then loses the rest, and
    // the second finds that out: all in one call.
    let committed = commit_through(&mut engine, 9).await;
    assert_eq!(
        committed
            .iter()
            .map(|(s, e, _)| (*s, *e))
            .collect::<Vec<_>>(),
        vec![(0, 9)],
        "the half already read is archived on its own"
    );
    assert_ne!(committed[0].2, orphan, "it is not the failed window");
    assert_eq!(mock.version_count(&orphan), 1, "the orphan is untouched");
    assert!(refused() > before, "the bound is counted refused");
    assert!(passes.load(std::sync::atomic::Ordering::SeqCst) >= 2);
    assert_eq!(engine.ranges_unfinished(&SOURCE), 0, "nothing is held");
}

/// #736, against a live broker: the limits were lowered to ten records after
/// the window `[0, 19]` failed. One `process_once` reads on until the window is
/// whole, and resolves to the object the failed attempt left. Before, it read
/// half, and `vtopctl process-once` dropped that half at exit, on every run.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn one_process_once_rebuilds_a_window_that_takes_two_reads() {
    let (topic, _cleanup) = fresh_topic("two_read_rebuild", 20).await;
    let dir = tempfile::tempdir().unwrap();
    let db = format!("sqlite://{}", dir.path().join("state.db").display());
    let group = unique_group("two-read-rebuild");
    let mut engine = engine_on(&db, dir.path(), &topic, &group).await;
    let mock = std::sync::Arc::new(vtop_upload::MockBackend::new().with_throttled_manifest_puts(1));
    let (start, end, orphan) = fail_first_window(&mut engine, &mock).await;
    assert_eq!((start, end), (0, 19));

    engine.config.batching.max_records = 10;
    let out = through_warm_up!("the rebuild", engine.process_once(SOURCE).await);
    let whole: Vec<_> = out.iter().map(|o| o.record_count).collect();
    assert_eq!(whole, [20], "one batch, not two halves: {out:?}");
    // A coordinator still warming up refuses the first commit; the next pass
    // makes it.
    let committed = commit_through(&mut engine, 19).await;
    assert_eq!(committed, [(0, 19, orphan.clone())]);
    assert_eq!(mock.version_count(&orphan), 1, "which was not put again");
}

/// The same with a second topic in the assignment and the default poll wait.
/// The later pass reads only the topic with the window, so the consumer is
/// assigned anew, and the broker has to deliver the rest within that wait. What
/// happens when it does not is the next test.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn beside_another_topic_one_process_once_rebuilds_a_window_that_takes_two_reads() {
    let (topic, _cleanup) = fresh_topic("beside_rebuild", 20).await;
    let _other = create_topic(&format!("{topic}_other")).await;
    let dir = tempfile::tempdir().unwrap();
    let db = format!("sqlite://{}", dir.path().join("state.db").display());
    let work = dir.path().to_str().unwrap();
    let mut cfg = vtop_cli::testkit::file_config(work, &db, vec![], "mock");
    cfg.sources.file = None;
    let mut kafka = kafka_cfg(&bootstrap(), &unique_group("beside-rebuild"));
    kafka.topic_include_regex = format!("^{topic}(_other)?$");
    cfg.sources.kafka = Some(kafka);
    assert_eq!(cfg.batching.source_poll_wait_ms, 250, "the default");
    let mut engine =
        vtop_cli::Engine::new(cfg, vtop_core::config::StreamsConfig { streams: vec![] })
            .await
            .expect("the engine starts");
    let mock = std::sync::Arc::new(vtop_upload::MockBackend::new().with_throttled_manifest_puts(1));
    let (start, end, orphan) = fail_first_window(&mut engine, &mock).await;
    assert_eq!((start, end), (0, 19));

    engine.config.batching.max_records = 10;
    let out = through_warm_up!("the rebuild", engine.process_once(SOURCE).await);
    let whole: Vec<_> = out.iter().map(|o| o.record_count).collect();
    assert_eq!(whole, [20], "in one run: {out:?}");
    let committed = commit_through(&mut engine, 19).await;
    assert_eq!(committed, [(0, 19, orphan)]);
}

/// #736, against a live broker: half of a failed window is read again and the
/// partition then delivers nothing. The run ends, commits no part of the
/// window and counts it as unfinished; the next process archives it once,
/// under the object the failed attempt left.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_rebuild_whose_partition_goes_silent_ends_and_is_archived_by_the_next_run() {
    let (topic, _cleanup) = fresh_topic("silent_rebuild", 20).await;
    let dir = tempfile::tempdir().unwrap();
    let db = format!("sqlite://{}", dir.path().join("state.db").display());
    let group = unique_group("silent-rebuild");
    let mut engine = engine_on(&db, dir.path(), &topic, &group).await;
    let mock = std::sync::Arc::new(vtop_upload::MockBackend::new().with_throttled_manifest_puts(1));
    let (_, end, orphan) = fail_first_window(&mut engine, &mock).await;
    assert_eq!(end, 19);

    engine.config.batching.max_records = 10;
    let passes = after_the_first_read(&mut engine, Then::Silence);
    let out = through_warm_up!("the silent run", engine.process_once(SOURCE).await);
    assert!(out.is_empty(), "half a window is not archived: {out:?}");
    assert_eq!(engine.ranges_unfinished(&SOURCE), 1, "and it is said");
    let passes = passes.load(std::sync::atomic::Ordering::SeqCst);
    assert_eq!(passes, 2, "it does not wait for the partition");
    assert!(committed_kafka(&engine).await.is_empty());
    drop(engine);

    let mut next = engine_on(&db, dir.path(), &topic, &group).await;
    next.config.batching.max_records = 10;
    next.backend = mock.clone();
    next.recover().await.expect("recovery");
    let committed = commit_through(&mut next, 19).await;
    assert_eq!(committed, [(0, 19, orphan.clone())]);
    assert_eq!(mock.version_count(&orphan), 1, "which was not put again");
}

/// Review of #626 PR 3, against a live broker: `batching.max_bytes` is
/// lowered after the window `[0, 19]` failed, and `max_records` is not, so
/// the window passes the record-count cap. A Kafka row records no
/// uncompressed size, so only the buffer can tell it is over 4x the current
/// byte limit. Once the held buffer goes over that cap, the hold is released
/// and counted `too_large`, and the window is sealed by the thresholds from
/// there. Before, it was held whole whatever its size.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn a_held_kafka_rebuild_over_four_times_the_byte_limit_is_released() {
    let (topic, _cleanup) = fresh_topic("byte_cap_rebuild", 20).await;
    let dir = tempfile::tempdir().unwrap();
    let db = format!("sqlite://{}", dir.path().join("state.db").display());
    let group = unique_group("byte-cap-rebuild");
    let mut engine = engine_on(&db, dir.path(), &topic, &group).await;
    let mock = std::sync::Arc::new(vtop_upload::MockBackend::new().with_throttled_manifest_puts(1));
    let (_, end, orphan) = fail_first_window(&mut engine, &mock).await;
    assert_eq!(end, 19);

    // Twenty records of about 50 bytes: the window is over 4x 100 bytes.
    engine.config.batching.max_bytes = 100;
    let too_large = || {
        vtop_core::telemetry::init()
            .unwrap()
            .replay_rebuilds_total
            .with_label_values(&["default", "kafka", "raw", "too_large"])
            .get()
    };
    let before = too_large();
    let committed = commit_through(&mut engine, 19).await;
    assert!(too_large() > before, "the held window is counted too_large");
    assert!(
        committed[0].1 < 19 && committed[0].2 != orphan,
        "it is released and sealed by the thresholds, not held whole: {committed:?}"
    );
}

/// The archive of a topic is the values of its records, as lines. What a
/// record has beside that is counted once per topic, and its value is still
/// archived.
#[tokio::test]
#[ignore = "requires a running Kafka broker"]
async fn what_the_archive_does_not_keep_of_a_record_is_counted() {
    use rdkafka::message::{Header, OwnedHeaders};
    use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
    const EVENTS: [&str; 4] = [
        "not_kept_null",
        "not_kept_newline",
        "not_kept_key",
        "not_kept_headers",
    ];
    // Over every topic; no other test here writes such records.
    let counted = || {
        let mx = vtop_core::telemetry::init().unwrap();
        EVENTS.map(|event| {
            let events = &mx.kafka_partition_events_total;
            events.with_label_values(&[event]).get()
        })
    };
    let (topic, _cleanup) = fresh_topic("not_kept", 5).await;
    let group = unique_group("not-kept");
    let mut adapter =
        KafkaSource::new(kafka_cfg(&bootstrap(), &group), TelemetryFormat::Cef).unwrap();
    let sources = [kafka_source(&topic)];
    let mut read = 0;
    while read < 5 {
        read += read_pass(&mut adapter, &sources).await[0];
    }
    let before = counted();

    let producer: BaseProducer = build_client_config(&kafka_cfg(&bootstrap(), "vtop-it-producer"))
        .unwrap()
        .create()
        .expect("producer");
    for _ in 0..2 {
        let headers = OwnedHeaders::new().insert(Header {
            key: "trace",
            value: Some("1"),
        });
        let tombstone = BaseRecord::<str, str>::to(&topic).key("k");
        producer.send(tombstone).expect("enqueue a tombstone");
        let two_lines = BaseRecord::<str, str>::to(&topic).payload("a\nb");
        producer
            .send(two_lines.headers(headers))
            .expect("enqueue two lines");
    }
    producer
        .flush(std::time::Duration::from_secs(10))
        .expect("flush produce");
    while read < 9 {
        read += read_pass(&mut adapter, &sources).await[0];
    }
    assert_eq!(counted(), before.map(|n| n + 1), "{EVENTS:?}, once each");
}
