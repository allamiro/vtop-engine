
/// Scratch only.
#[test]
#[ignore]
fn how_long_a_comparison_takes() {
    for v2 in [false, true] {
        for size in [100_usize, 1000] {
            const REQUESTS: u64 = 200;
            const EACH: u64 = 100;
            let mut cluster = Cluster::new(v2);
            let range = cluster.range.clone();
            let run = cluster.start(EPOCH, &[AWAY, THERE]);
            let value = "x".repeat(size);
            let batch = vec![value.as_str(); EACH as usize];
            for request in 0..REQUESTS {
                run.write_all(&range, PRODUCER, request * EACH, &batch);
            }
            let end = run.leader.local_offsets().0;
            let mut end = end;
            let mut nudges = 0;
            while !await_within(Duration::from_secs(4), || cluster.followers[AWAY].next_offset() == end) {
                println!("SPEED behind: at {} of {end}, connected {}", cluster.followers[AWAY].next_offset(), run.connected(AWAY));
                assert!(nudges < 3);
                run.write_all(&range, PRODUCER, (REQUESTS + nudges) * EACH, &batch);
                nudges += 1;
                end = run.leader.local_offsets().0;
            }
            cluster.stop(run);
            for marked in [true, false] {
                let mut run = cluster.start(EPOCH, &[]);
                if !marked {
                    let _ = std::fs::remove_file(cluster.dirs[AWAY].path().join("committed-floor"));
                }
                cluster.restart_follower(&mut run, AWAY);
                let peer = Peer::new(&cluster.followers[AWAY], false);
                let from = Instant::now();
                cluster.serve(&mut run, AWAY, Arc::clone(&peer));
                while !run.connected(AWAY) {
                    assert!(from.elapsed() < Duration::from_secs(120));
                    std::thread::sleep(Duration::from_millis(1));
                }
                let took = from.elapsed();
                let (records, bytes) = peer.take_sent();
                println!("SPEED v2={v2} value={size} mark={marked}: {records} records, {bytes} bytes of values in {took:?}");
                drop(peer);
                cluster.stop(run);
            }
        }
    }
}
