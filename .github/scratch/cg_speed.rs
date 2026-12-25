//! Scratch: the rows of one file in a ledger of a million, with the memory of
//! this process.
use vtop_core::types::{ContentFingerprint, ProgressMarker, SourceType};
use vtop_state::{PgStateStore, SqliteStateStore, StateStore};

fn status(key: &str) -> u64 {
    let text = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = text.lines().find(|l| l.starts_with(key)).unwrap();
    line.split_whitespace().nth(1).unwrap().parse::<u64>().unwrap() / 1024
}

/// Cut where the path, the start and the end go in.
fn marker() -> String {
    let mut chain = vtop_core::checksum::PrefixChain::new();
    chain.update(b"one\n");
    let page = ContentFingerprint::of(b"one\n");
    serde_json::to_string(&ProgressMarker::File {
        path: "PATH".into(),
        inode: Some(1),
        start_byte: 987654321,
        end_byte: 987654322,
        file_size: 987654322,
        mtime: "2030-01-01T00:00:00Z".into(),
        content_fingerprint: page.clone(),
        tail_fingerprint: page,
        ctime: Some("2030-01-01T00:00:00Z".into()),
        prefix_digest: Some(chain.digest()),
    })
    .unwrap()
}

async fn measure(store: &dyn StateStore, at: &str, all: usize) {
    for (path, want) in [("/log/large.log", 100_000), ("/log/f7.log", 1_000), ("/log/none.log", 0)] {
        for round in 1..=2 {
            std::fs::write("/proc/self/clear_refs", "5").unwrap();
            let (before, started) = (status("VmRSS"), std::time::Instant::now());
            let mut rows = Vec::new();
            let mut keep = |row: vtop_state::FileRange| { rows.push(row); Ok(()) };
            store.for_each_file_range(SourceType::File, &[path.to_string()], &mut keep).await.unwrap();
            let took = started.elapsed();
            assert_eq!(rows.len(), want);
            assert!(rows.windows(2).all(|two| two[1].end_byte == two[0].start_byte));
            println!("SUMMARY {at}, {want} rows of the file among {all}, round {round}: {took:.2?}, {before} -> peak {} MiB", status("VmHWM"));
        }
    }
    let started = std::time::Instant::now();
    let rows = store.committed_cursors_by_file(SourceType::File).await.unwrap();
    println!("SUMMARY {at}, for comparison committed_cursors_by_file ({} files): {:.2?}", rows.len(), started.elapsed());
}

fn leak(sql: String) -> &'static str {
    Box::leak(sql.into_boxed_str())
}

// (files, rows of each)
const STEPS: [(&str, usize, usize); 2] = [("f", 900, 1_000), ("large", 1, 100_000)];

#[tokio::test]
#[ignore]
async fn sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("state.db").display());
    let store = SqliteStateStore::connect(&url).await.unwrap();
    store.execute_raw("DROP TRIGGER trg_batches_insert_as_batching;").await.unwrap();
    let m = marker();
    for (name, files, each) in STEPS {
        let of = if files == 1 { format!("'/log/{name}.log'") } else { format!("'/log/{name}' || (i % {files}) || '.log'") };
        let m = format!("replace(replace(replace('{m}', 'PATH', {of}), '987654321', (i / {files}) * 100), '987654322', (i / {files}) * 100 + 100)");
        store.execute_raw(leak(format!(
            "INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state, \
             progress_start_json, progress_end_json, created_at, updated_at, claim_gen) \
             WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i + 1 < {}) \
             SELECT printf('{name}%08d', i), 'd', 'file', {of}, 'raw', 'source_committed', {m}, {m}, \
               printf('2030-01-01T00:%02d:%02d.%06dZ', (i / 1000) / 60, (i / 1000) % 60, i % 1000), '2030-01-01T00:00:00.000Z', 0 FROM n;",
            files * each
        ))).await.unwrap();
    }
    measure(&store, "SQLite", 1_000_000).await;
}

#[tokio::test]
#[ignore]
async fn postgres() {
    let url = std::env::var("VTOP_TEST_POSTGRES").unwrap();
    vtop_state::migrate_state_store(&url).await.unwrap();
    let store = PgStateStore::connect(&url).await.unwrap();
    store.execute_raw("ALTER TABLE batches DISABLE TRIGGER USER;").await.unwrap();
    let m = marker();
    for (name, files, each) in STEPS {
        let of = if files == 1 { format!("'/log/{name}.log'") } else { format!("'/log/{name}' || (i % {files}) || '.log'") };
        let m = format!("replace(replace(replace('{m}', 'PATH', {of}), '987654321', ((i / {files}) * 100)::text), '987654322', ((i / {files}) * 100 + 100)::text)");
        store.execute_raw(leak(format!(
            "INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state, \
             progress_start_json, progress_end_json, record_count, created_at, updated_at) \
             SELECT '{name}' || lpad(i::text, 8, '0'), 'd', 'file', {of}, 'raw', 'source_committed', {m}, {m}, 1, \
               to_char(timestamp '2030-01-01' + i * interval '1 millisecond', 'YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"'), '2030-01-01T00:00:00.000000Z' \
             FROM generate_series(0, {} - 1) AS i;",
            files * each
        ))).await.unwrap();
    }
    measure(&store, "PostgreSQL 18", 1_000_000).await;
}
