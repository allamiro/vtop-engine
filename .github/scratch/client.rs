
// Not for main: a real client near its last sequence number, against the real
// gateway, broker and log of the tests above.

/// Every client is producer 7, whose records the log has.
struct AsProducer7(Arc<NativeBridge>);

impl Bridge for AsProducer7 {
    fn topics(&self) -> Vec<String> {
        self.0.topics()
    }
    fn produce(
        &self,
        topic: &str,
        batches: &[RecordBatch],
        sequenced: Option<Sequenced>,
    ) -> Result<Appended, ErrorCode> {
        let who = sequenced.map(|client| Sequenced {
            producer_id: 7,
            ..client
        });
        // A slow disk, so that the client has all its requests under way.
        if who.is_some_and(|client| client.producer_epoch == 0) {
            std::thread::sleep(Duration::from_millis(100));
        }
        let told = self.0.produce(topic, batches, who);
        let records: usize = batches.iter().map(|batch| batch.records.len()).sum();
        let (epoch, first) = who.map_or((-1, -1), |w| (w.producer_epoch, w.first_sequence));
        println!(
            "BROKER epoch {epoch} first {first} records {records}: {:?}",
            told.as_ref().map(|appended| appended.base_offset)
        );
        told
    }
    fn fetch(&self, topic: &str, offset: i64, max_bytes: usize) -> Result<vtop_kafka::Fetched, ErrorCode> {
        self.0.fetch(topic, offset, max_bytes)
    }
    fn bounds(&self, topic: &str) -> Result<(i64, i64), ErrorCode> {
        self.0.bounds(topic)
    }
}

fn setting(name: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| panic!("{name} is not set"))
}

/// Runs CLIENT, which sends the records 0, 1, 2... from START on and prints "ack N"
/// or "fail N why" for each, and "fatal why". With DROP the connection is cut once,
/// when the refusal of the last number is on its way to the client.
#[test]
fn a_real_client_near_its_last_sequence() {
    let start: u64 = setting("START").parse().unwrap();
    let drop_it = std::env::var("DROP").is_ok_and(|v| v == "1");
    let c = cluster_at(Format::V2, Some(groups()), start);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let listener = runtime
        .block_on(tokio::net::TcpListener::bind("127.0.0.1:0"))
        .unwrap();
    let own = listener.local_addr().unwrap().port();
    let port = if drop_it { 19_092 } else { own };
    let gateway = Gateway::new(
        Arc::new(AsProducer7(c.bridge.clone())) as Arc<dyn Bridge>,
        GatewayConfig {
            advertised_port: i32::from(port),
            ..GatewayConfig::default()
        },
    );
    runtime.spawn(async move {
        let (_keep, shutdown) = tokio::sync::watch::channel(false);
        let _ = gateway.serve(listener, shutdown).await;
    });
    let proxy = drop_it.then(|| {
        let proxy = std::process::Command::new("python3")
            .args(["-u", &setting("DROP_PY"), "19092", &own.to_string()])
            .spawn()
            .unwrap();
        std::thread::sleep(Duration::from_secs(1));
        proxy
    });
    let began = Instant::now();
    let client = std::process::Command::new("sh")
        .args(["-c", &setting("CLIENT")])
        .env("BOOTSTRAP", format!("127.0.0.1:{port}"))
        .env("START_SEQ", start.to_string())
        .output()
        .unwrap();
    let took = began.elapsed();
    if let Some(mut proxy) = proxy {
        proxy.kill().unwrap();
        proxy.wait().unwrap();
    }
    let said = String::from_utf8_lossy(&client.stdout).into_owned();
    println!("{said}\n{}", String::from_utf8_lossy(&client.stderr));
    let numbers = |word: &str| -> Vec<usize> {
        said.lines()
            .filter_map(|line| line.strip_prefix(word)?.split(' ').next()?.parse().ok())
            .collect()
    };
    let (acked, failed) = (numbers("ack "), numbers("fail "));

    let mut log: Vec<usize> = Vec::new();
    let end = c.log_end() as i64;
    let mut at = REMOVED as i64;
    while at < end {
        let some = common::values(&c.bridge.fetch(TOPIC, at, 1 << 20).unwrap().records);
        assert!(!some.is_empty());
        at += some.len() as i64;
        log.extend(some.iter().map(|value| value.trim_end_matches('.').parse::<usize>().unwrap()));
    }
    let there: std::collections::BTreeSet<_> = log.iter().copied().collect();
    let lost: Vec<_> = acked.iter().filter(|n| !there.contains(*n)).collect();
    let twice = log.len() - there.len();
    let turned = log.windows(2).filter(|pair| pair[1] < pair[0]).count();
    let fatal = said.lines().any(|line| line.starts_with("fatal"));
    println!(
        "RESULT told delivered {}, of those not in the log {} {lost:?}, told failed {} {failed:?}, \
         in the log twice {twice}, places where the order turns {turned}, fatal {fatal}, {} ms",
        acked.len(),
        lost.len(),
        failed.len(),
        took.as_millis()
    );
    assert!(client.status.success(), "{}", client.status);
    assert_eq!(acked.len() + failed.len(), 200, "every record is answered");
    match setting("EXPECT").as_str() {
        "lost" => assert!(!lost.is_empty()),
        "fatal" => assert!(fatal && lost.is_empty()),
        // Released code, which loses records in some of these runs. Nothing to prove.
        "either" => {}
        // The dropped connection: whatever the client does, nothing is claimed
        // that is not there.
        "not lost" => assert!(lost.is_empty()),
        "one failed" => {
            assert!(lost.is_empty() && !fatal && twice == 0 && turned == 0);
            assert!(failed.len() <= 10 && !failed.is_empty(), "one batch");
        }
        other => panic!("{other}"),
    }
}
