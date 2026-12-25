"""Scratch: a test of the loss for code without the every-source table."""
p = "crates/vtop-cli/src/engine.rs"
s = open(p).read()
mark = "    impl GatedObjects {\n        fn new()"
assert s.count(mark) == 1
at = s.index(mark)
test = r'''
    /// Passes until the uploads and commits of all that was read are done.
    async fn passes(engine: &mut Engine) {
        for _ in 0..200 {
            let _ = engine.run_source(SourceType::File, true).await;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn scratch_a_copy_over_a_lost_range() {
        for (whole, new_lines) in [(false, false), (false, true), (true, false), (true, true)] {
            let dir = tempfile::tempdir().unwrap();
            let log = dir.path().join("app.log");
            let url = format!("sqlite://{}", dir.path().join("state.db").display());
            let work = dir.path().join("work");
            let mut cfg = file_config(
                work.to_str().unwrap(),
                &url,
                vec![log.to_string_lossy().into_owned()],
                "mock",
            );
            cfg.batching.max_records = 2;
            cfg.sources.file.as_mut().unwrap().whole_file = whole;
            cfg.batching.max_batch_age_seconds = 3_600;
            cfg.compression.kind = vtop_core::types::CompressionType::None;
            let store = GatedObjects::new();
            let text: String = (0..5).map(|n| format!("line {n:04} {}\n", "x".repeat(9))).collect();
            assert_eq!(text.len(), 100);
            {
                let mut engine = Engine::new(cfg.clone(), StreamsConfig { streams: vec![] }).await.unwrap();
                engine.backend = store.clone();
                engine.recover().await.unwrap();
                let gate = store.gate("b40-80");
                store.refuse_once("b40-80");
                for n in 0..5usize {
                    std::fs::write(&log, &text[..(n + 1) * 20]).unwrap();
                    for _ in 0..2_000 {
                        let made = engine.store.list_batches().await.unwrap().len();
                        let waits = engine.pending.values().any(|b| !b.is_empty());
                        if made == n.div_ceil(2) && waits == (n % 2 == 0) {
                            break;
                        }
                        let _ = engine.run_source(SourceType::File, false).await;
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }
                std::fs::copy(&log, dir.path().join("app.log.1")).unwrap();
                std::fs::OpenOptions::new().write(true).open(&log).unwrap().set_len(0).unwrap();
                gate.add_permits(1_000_000);
                // The last line is still held when the second batch fails.
                for _ in 0..50 {
                    let _ = engine.run_source(SourceType::File, false).await;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                passes(&mut engine).await;
                if new_lines {
                    std::fs::write(&log, "new line\n").unwrap();
                    passes(&mut engine).await;
                }
            }
            cfg.sources.file.as_mut().unwrap().paths =
                vec![dir.path().join("app.log*").to_string_lossy().into_owned()];
            let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] }).await.unwrap();
            engine.backend = store.clone();
            engine.recover().await.unwrap();
            passes(&mut engine).await;
            let mut ranges = Vec::new();
            let mut covered = [false; 100];
            for row in engine.store.list_batches().await.unwrap() {
                let (from, to) = (start_position(&row.progress_start), end_position(&row.progress_end));
                ranges.push(format!("{} {from}..{to} {}", row.source_name.rsplit('/').next().unwrap(), row.state));
                if row.state == BatchState::SourceCommitted && row.record_count.unwrap_or(0) > 0 && to > 9 {
                    covered[from as usize..(to as usize).min(100)].fill(true);
                }
            }
            ranges.sort();
            println!("SUMMARY whole files {whole}, new lines {new_lines}: {ranges:#?}");
            let lost: Vec<usize> = (0..100).filter(|n| !covered[*n]).collect();
            println!("SUMMARY whole files {whole}, new lines {new_lines}: lost {:?}..={:?}", lost.first(), lost.last());
        }
    }

'''
open(p, "w").write(s[:at] + test + s[at:])
