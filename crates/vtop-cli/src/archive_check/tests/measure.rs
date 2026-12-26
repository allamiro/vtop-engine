//! A measurement, to be run by hand.

use std::os::unix::fs::MetadataExt;

use super::*;

/// Peak memory and time for one renamed file with a long history: on Linux, and
/// alone in its process. `VTOP_TEST_ROWS` says how many batches it had.
#[ignore = "a measurement"]
#[tokio::test]
async fn measure_a_long_history() {
    let rows: u64 = std::env::var("VTOP_TEST_ROWS").unwrap().parse().unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("file").display().to_string();
    let text = vec![b'a'; rows as usize * 10 + 10_000];
    std::fs::write(&path, &text).unwrap();
    let inode = std::fs::metadata(&path).unwrap().ino();
    let url = format!("sqlite://{}/ledger.db?mode=rwc", dir.path().display());
    let store = SqliteStateStore::connect(&url).await.unwrap();
    let bucket = Bucket::default();
    // One row as the engine writes it, and copies of it further up in the file.
    commit_of(
        &store,
        &bucket,
        "/log",
        Some(inode),
        0,
        (9_990, 10_000),
        Some(&text[..10_000]),
    )
    .await;
    let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
    let columns = "tenant, source_type, source_name, format, object_uri, manifest_uri, \
                   object_size_bytes, updated_at";
    let sql = format!(
        "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {rows}) \
         INSERT INTO batches (batch_id, state, created_at, progress_start_json, \
                              progress_end_json, {columns}) \
         SELECT printf('log-%09d', i), 'batching', printf('2026-01-02T00:00:00.%09d+00:00', i), \
                json_set(progress_start_json, '$.start_byte', 9990 + i * 10, \
                         '$.end_byte', 9990 + i * 10), \
                json_set(progress_end_json, '$.start_byte', 9999 + i * 10, \
                         '$.end_byte', 10000 + i * 10), {columns} \
           FROM n, (SELECT * FROM batches WHERE batch_id = 'log-00000'); \
         UPDATE batches SET state = 'verified' WHERE state = 'batching'; \
         UPDATE batches SET state = 'source_committed' WHERE state = 'verified';"
    );
    sqlx::raw_sql(sqlx::AssertSqlSafe(sql))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let store: Arc<dyn StateStore> = Arc::new(store);
    let question = ArchiveQuestion {
        path,
        inode,
        end_byte: text.len() as u64,
    };
    drop(text);
    let peak = |what: &str| -> u64 {
        let status = std::fs::read_to_string("/proc/self/status").unwrap();
        let line = status.lines().find(|line| line.starts_with(what)).unwrap();
        line.split_whitespace().nth(1).unwrap().parse().unwrap()
    };
    // Sets the peak back to what is in use.
    std::fs::write("/proc/self/clear_refs", "5").unwrap();
    let (before, started) = (peak("VmRSS:"), Instant::now());
    let (sender, mut answers) = unbounded_channel();
    ask(store, Arc::new(bucket), vec![question], sender).await;
    let answer = answers.try_recv().unwrap();
    println!(
        "{rows} batches: {:?}, {:?}, {} KiB more at the peak",
        answer.answer,
        started.elapsed(),
        peak("VmHWM:") - before
    );
    assert_eq!(answer.answer, ArchiveAnswer::There, "{:?}", answer.why);
}
