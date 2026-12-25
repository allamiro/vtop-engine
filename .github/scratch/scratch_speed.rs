//! Scratch: the by-file query and the one for replaced contents over a large
//! ledger, through the stores, with the memory of this process.
use vtop_core::state_machine::BatchState;
use vtop_core::types::{ContentFingerprint, ProgressMarker, SourceType};
use vtop_state::{PgStateStore, SqliteStateStore, StateStore};

const FILES: usize = 100_000;
const ROWS: usize = 10;
const ONE_FILE: usize = 100_000;

fn status(key: &str) -> u64 {
    let text = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = text.lines().find(|l| l.starts_with(key)).unwrap();
    line.split_whitespace().nth(1).unwrap().parse::<u64>().unwrap() / 1024
}

fn marker() -> String {
    let mut chain = vtop_core::checksum::PrefixChain::new();
    chain.update(b"one\n");
    let page = ContentFingerprint::of(b"one\n");
    serde_json::to_string(&ProgressMarker::File {
        path: "/var/log/app.log".into(),
        inode: Some(1),
        start_byte: 0,
        end_byte: 4,
        file_size: 4,
        mtime: "2030-01-01T00:00:00Z".into(),
        content_fingerprint: page.clone(),
        tail_fingerprint: page,
        ctime: Some("2030-01-01T00:00:00Z".into()),
        prefix_digest: Some(chain.digest()),
    })
    .unwrap()
}

async fn measure(store: &dyn StateStore, at: &str) {
    for round in 1..=2 {
        std::fs::write("/proc/self/clear_refs", "5").unwrap();
        let before = status("VmRSS");
        let started = std::time::Instant::now();
        let mut newest = 0;
        let count = &mut |rows: Vec<vtop_state::CommittedCursor>| {
            newest += rows.len();
            Ok(())
        };
        let read = store.for_each_committed_path(SourceType::File, count);
        read.await.unwrap();
        let by_file = started.elapsed();
        let mid = status("VmHWM");
        std::fs::write("/proc/self/clear_refs", "5").unwrap();
        let started = std::time::Instant::now();
        let mut replaced = 0;
        let count = &mut |_| {
            replaced += 1;
            Ok(())
        };
        let read = store.for_each_replaced_content(SourceType::File, count);
        read.await.unwrap();
        let took = started.elapsed();
        let peak = status("VmHWM");
        // The third query: the 100,000 ranges of one file, then 64 files of ten.
        for (what, paths, want) in [
            ("one file", vec!["/var/log/one.log".to_string()], ONE_FILE),
            ("64 files", (0..64).map(|i| format!("/var/log/{i:06}.log")).collect(), 64 * ROWS),
        ] {
            std::fs::write("/proc/self/clear_refs", "5").unwrap();
            let started = std::time::Instant::now();
            let mut ranges = 0;
            let count = &mut |_| {
                ranges += 1;
                Ok(())
            };
            let read = store.for_each_file_range(SourceType::File, &paths, count);
            read.await.unwrap();
            let (took, peak) = (started.elapsed(), status("VmHWM"));
            println!("SUMMARY {at}, round {round}: ranges of {what} {ranges} in {took:.2?} (peak {peak} MiB)");
            assert_eq!(ranges, want);
        }
        println!(
            "SUMMARY {at}, round {round}: newest rows {newest} in {by_file:.2?} (peak {mid} MiB); \
             replaced contents {replaced} in {took:.2?} (peak {peak} MiB); {before} MiB before"
        );
        assert_eq!(newest, FILES + 1);
        assert_eq!(replaced, FILES * (ROWS / 2 - 1) + ONE_FILE - 1);
        assert!(took < by_file * 10, "{took:?} against {by_file:?}");
    }
}

fn leak(sql: String) -> &'static str {
    Box::leak(sql.into_boxed_str())
}

#[tokio::test]
#[ignore]
async fn sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("state.db").display());
    let store = SqliteStateStore::connect(&url).await.unwrap();
    let m = marker();
    // Row k of a file: contents of two rows, [0, 100) and [100, 200).
    let fill = |tag: &str, n: usize, path: &str, inode: &str, start: &str, end: &str, second: &str| {
        leak(format!(
            "INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state, \
             progress_start_json, progress_end_json, created_at, updated_at, claim_gen) \
             WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i + 1 < {n}), \
             marker(i, m) AS (SELECT i, json_set('{m}', '$.path', {path}, '$.inode', {inode}, \
               '$.start_byte', {start}, '$.end_byte', {end}, '$.file_size', {end}) FROM n) \
             SELECT printf('{tag}%08d', i), 'd', 'file', json_extract(m, '$.path'), 'raw', 'source_committed', m, m, \
               strftime('%Y-%m-%dT%H:%M:%S.000Z', 1900000000 + {second}, 'unixepoch'), \
               '2030-01-01T00:00:00.000Z', 0 FROM marker;"
        ))
    };
    store
        .execute_raw("DROP TRIGGER trg_batches_insert_as_batching;")
        .await
        .unwrap();
    let many = fill(
        "m",
        FILES * ROWS,
        &format!("printf('/var/log/%06d.log', i % {FILES})"),
        &format!("i % {FILES} + 2"),
        &format!("(i / {FILES}) % 2 * 100"),
        &format!("(i / {FILES}) % 2 * 100 + 100"),
        &format!("i / {FILES}"),
    );
    store.execute_raw(many).await.unwrap();
    let one = fill("o", ONE_FILE, "'/var/log/one.log'", "1", "0", "100", "i");
    store.execute_raw(one).await.unwrap();
    println!("filled, state {}", BatchState::SourceCommitted.as_str());
    measure(&store, "SQLite").await;
}

#[cfg(feature = "postgres")]
#[tokio::test]
#[ignore]
async fn postgres() {
    let url = std::env::var("VTOP_SPEED_PG").unwrap();
    let name = std::env::var("VTOP_SPEED_NAME").unwrap();
    vtop_state::migrate_state_store(&url).await.unwrap();
    let store = PgStateStore::connect(&url).await.unwrap();
    let m = marker();
    let fill = |tag: &str, n: usize, path: &str, inode: &str, start: &str, end: &str, second: &str| {
        leak(format!(
            "INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state, \
             progress_start_json, progress_end_json, record_count, created_at, updated_at) \
             SELECT '{tag}' || lpad(i::text, 8, '0'), 'd', 'file', m::jsonb ->> 'path', 'raw', 'source_committed', m, m, 1, \
               to_char(timestamp '2030-01-01' + ({second}) * interval '1 second', 'YYYY-MM-DD\"T\"HH24:MI:SS\".000000Z\"'), \
               '2030-01-01T00:00:00.000000Z' \
             FROM (SELECT i, ('{m}'::jsonb || jsonb_build_object('path', {path}, 'inode', {inode}, \
               'start_byte', {start}, 'end_byte', {end}, 'file_size', {end}))::text AS m \
               FROM generate_series(0, {n} - 1) AS i) AS markers;"
        ))
    };
    store
        .execute_raw(
            "ALTER TABLE batches DISABLE TRIGGER USER; ALTER TABLE batches SET (autovacuum_enabled = off);",
        )
        .await
        .unwrap();
    let many = fill(
        "m",
        FILES * ROWS,
        &format!("'/var/log/' || lpad((i % {FILES})::text, 6, '0') || '.log'"),
        &format!("i % {FILES} + 2"),
        &format!("(i / {FILES}) % 2 * 100"),
        &format!("(i / {FILES}) % 2 * 100 + 100"),
        &format!("i / {FILES}"),
    );
    store.execute_raw(many).await.unwrap();
    let one = fill("o", ONE_FILE, "'/var/log/one.log'::text", "1", "0", "100", "i");
    store.execute_raw(one).await.unwrap();
    measure(&store, &format!("{name}, not analyzed")).await;
    store.execute_raw("VACUUM ANALYZE batches").await.unwrap();
    measure(&store, &format!("{name}, analyzed")).await;
}
