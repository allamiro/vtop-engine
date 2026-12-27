"""Time per call of the two reads on a path of 300,000 rows. With `without` as the argument: without the change."""
import sys
G, B = "crates/vtop-state/src/pg_store.rs", "crates/vtop-state/tests/pg_battery.rs"
if "without" in sys.argv:
    s = open(G).read()
    old = "SET LOCAL enable_sort = off"
    assert s.count(old) == 1
    open(G, "w").write(s.replace(old, "SELECT 1"))
which = "without the change" if "without" in sys.argv else "with the change"
t = open(B).read()
if "measure_two_reads" not in t:
    t += '''
#[tokio::test]
#[ignore = "a measurement"]
async fn measure_two_reads() {
    use vtop_core::types::SourceType;
    let which = std::env::var("WHICH").unwrap();
    let url = std::env::var("VTOP_TEST_POSTGRES").unwrap();
    PgStateStore::migrate(&url).await.unwrap();
    let store = PgStateStore::connect(&url).await.unwrap();
    let page = |name: &str| format!(", '{name}', json_build_object('len', 4096, 'block', 65536, 'chain', md5('a'||i)||md5('b'||i), 'sha256', md5('c'||i)||md5('d'||i))");
    let pages = ["content_fingerprint", "tail_fingerprint", "prefix_digest"].map(page).concat();
    for rows in [20_000u64, 300_000] {
        store.execute_raw("DELETE FROM pg_statistic WHERE starelid::regclass::text LIKE '%batches%'; ALTER TABLE batches SET (autovacuum_enabled = false); TRUNCATE batches").await.unwrap();
        let sql = test_battery::a_long_history_postgres("history", rows).replace("'mtime', ''", &format!("'mtime', '2026-01-01T00:00:00.000000000+00:00'{pages}"));
        store.execute_raw(&sql).await.unwrap();
        for statistics in ["no statistics", "statistics"] {
            if statistics == "statistics" { store.execute_raw("ANALYZE batches").await.unwrap(); }
            for (what, inode, at) in [("is_committed_from, a file with rows", 1, rows * 5), ("is_committed_from, a file without", 3, rows * 5), ("a page of 100 rows", 0, 0)] {
                let mut took = Vec::new();
                for _ in 0..21 {
                    let t = std::time::Instant::now();
                    if inode == 0 {
                        assert_eq!(store.committed_batches_of_path(SourceType::File, "/history.log", None, 100).await.unwrap().len(), 100);
                    } else {
                        assert_eq!(store.is_committed_from(SourceType::File, "/history.log", inode, at).await.unwrap(), inode == 1);
                    }
                    took.push(t.elapsed().as_secs_f64() * 1000.0);
                }
                took.sort_by(f64::total_cmp);
                println!("CALL {which}, {rows} rows, {statistics}: {what}: median {:.2} ms, longest {:.2} ms, of 21", took[10], took[20]);
            }
        }
    }
}
'''
    open(B, "w").write(t)
print(which)
