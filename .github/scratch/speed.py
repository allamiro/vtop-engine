"""Scratch: adds a timing test to refused_range.rs."""
p = "crates/vtop-cli/src/refused_range.rs"
s = open(p).read().rstrip()
assert s.endswith("}")
s = s[:-1] + r'''
    fn status(key: &str) -> u64 {
        let text = std::fs::read_to_string("/proc/self/status").unwrap();
        let line = text.lines().find(|l| l.starts_with(key)).unwrap();
        line.split_whitespace().nth(1).unwrap().parse::<u64>().unwrap() / 1024
    }

    /// 100,000 committed batches of one file; 1 and 128 refused ranges of it.
    #[tokio::test]
    #[ignore]
    async fn scratch_speed() {
        const ROWS: usize = 100_000;
        let url = std::env::var("SPEED_URL").unwrap();
        vtop_state::migrate_state_store(&url).await.ok();
        let store = vtop_state::connect_state_store(&url).await.unwrap();
        let text = "0123456789".repeat(10_000);
        let row = read(SourceType::File, &text, (0, 10));
        let m = serde_json::to_string(&row.progress_end).unwrap();
        let columns = "batch_id, tenant, source_type, source_name, format, state, \
                       progress_start_json, progress_end_json, object_uri, object_sha256, \
                       record_count, created_at, updated_at";
        let out = if let Some(file) = url.strip_prefix("sqlite://") {
            let sql = format!(
                "DROP TRIGGER trg_batches_insert_as_batching; \
                 INSERT INTO batches ({columns}, claim_gen) \
                 WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i + 1 < {ROWS}), \
                 k(i, m) AS (SELECT i, json_set('{m}', '$.start_byte', i * 10, '$.end_byte', i * 10 + 10) FROM n) \
                 SELECT printf('b%08d', i), 't', 'file', '/a.log', 'raw', 'source_committed', m, m, 's3://b/' || i, \
                   printf('%064d', i), 1, '2030-01-01T00:00:00.000Z', '2030-01-01T00:00:00.000Z', 0 FROM k;"
            );
            std::process::Command::new("sqlite3").arg(file).arg(sql).output().unwrap()
        } else {
            let sql = format!(
                "ALTER TABLE batches DISABLE TRIGGER USER; INSERT INTO batches ({columns}) \
                 SELECT 'b' || i, 't', 'file', '/a.log', 'raw', 'source_committed', m, m, 's3://b/' || i, \
                   lpad(i::text, 64, '0'), 1, '2030-01-01T00:00:00.000000Z', '2030-01-01T00:00:00.000000Z' \
                 FROM (SELECT i, ('{m}'::jsonb || jsonb_build_object('start_byte', i * 10, 'end_byte', i * 10 + 10))::text AS m \
                   FROM generate_series(0, {ROWS} - 1) AS i) AS k;"
            );
            let mut psql = std::process::Command::new("psql");
            psql.arg(&url).args(["-v", "ON_ERROR_STOP=1", "-c", &sql]).output().unwrap()
        };
        assert!(out.status.success(), "{out:?}");
        for ranges in [0, 1, 128] {
            let failed = |n: usize| {
                let mut row = row.clone();
                for marker in [&mut row.progress_start, &mut row.progress_end] {
                    *marker = at(marker, (n as i128 * 10, n as i128 * 10 + 10));
                }
                RefusedRange::new(row)
            };
            let mut windows: Vec<RefusedRange> = (0..ranges).map(failed).collect();
            std::fs::write("/proc/self/clear_refs", "5").unwrap();
            let before = status("VmRSS");
            let started = std::time::Instant::now();
            let mut rows = 0;
            let visit = &mut |row: BatchRecord| {
                rows += 1;
                windows.iter_mut().for_each(|window| window.archived(&row));
                Ok(())
            };
            store.for_each_batch(visit).await.unwrap();
            println!(
                "SUMMARY {}: {rows} rows, {ranges} refused ranges, {:.2?}, {before} MiB before, peak {} MiB",
                url.split(':').next().unwrap(),
                started.elapsed(),
                status("VmHWM"),
            );
            assert_eq!(rows, ROWS);
        }
    }
}
'''
open(p, "w").write(s)
