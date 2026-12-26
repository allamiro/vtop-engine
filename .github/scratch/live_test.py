"""Scratch only: a topic that holds nothing but an aborted transaction, read by
the adapter from a real broker. Goes into the adapter's own test module."""
p = "crates/vtop-adapters/src/kafka_source.rs"
s = open(p).read()
at = "    /// The look for what retention removed also names the partitions that wait:\n"
assert s.count(at) == 1
s = s.replace(at, '''    #[tokio::test]
    #[ignore = "needs a broker"]
    async fn scratch_an_aborted_transaction_does_not_wait() {
        use rdkafka::producer::{BaseProducer, BaseRecord, Producer};
        let server = std::env::var("VTOP_TEST_KAFKA").unwrap();
        let topic = std::env::var("ABORTED_TOPIC").unwrap();
        let limit = Duration::from_secs(60);
        let producer: BaseProducer = rdkafka::ClientConfig::new()
            .set("bootstrap.servers", &server)
            .set("transactional.id", "scratch-aborts")
            .create()
            .unwrap();
        producer.init_transactions(limit).unwrap();
        producer.begin_transaction().unwrap();
        for _ in 0..3 {
            let record = BaseRecord::<(), str>::to(&topic).partition(0);
            producer.send(record.payload("x")).unwrap();
        }
        producer.flush(limit).unwrap();
        producer.abort_transaction(limit).unwrap();
        let mut cfg = cfg();
        cfg.bootstrap_servers = vec![server];
        cfg.consumer_group = format!("scratch-{topic}");
        cfg.topic_include_regex = format!("^{topic}$");
        let mut src = KafkaSource::new(cfg, TelemetryFormat::Raw).unwrap();
        let sources = src.discover_sources().await.unwrap();
        assert_eq!(sources.len(), 1);
        for _ in 0..30 {
            let wait = Duration::from_millis(500);
            // The coordinator of a new group can need a moment.
            if let Err(error) = src.read_all_batch_candidates(&sources, 10, 1_000_000, wait).await {
                println!("a pass failed: {error}");
            }
        }
        let consumer = src.consumer().unwrap();
        let ends = consumer.fetch_watermarks(&topic, 0, limit).unwrap();
        let at = positions(consumer);
        println!("the log goes from {} to {}, the client is at {at:?}", ends.0, ends.1);
        assert!(ends.1 - ends.0 >= 4, "three records and a marker");
        for _ in 0..2 {
            src.last_retention_check = None;
            src.report_retention_gaps();
            src.waiting.age(crate::waiting::NAMED_AFTER);
        }
        let found = src.waiting.too_long(Instant::now());
        assert_eq!(found.map_or(String::new(), |found| found.named), "");
    }

''' + at)
open(p, "w").write(s)
