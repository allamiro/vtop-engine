"""Add the measurements to the tests: the new answer and the one from the whole path, on one ledger."""
S, P, B = "crates/vtop-state/src/sqlite_store.rs", "crates/vtop-state/tests/pg_battery.rs", "crates/vtop-state/src/test_battery.rs"
def put(path, old, new, count=1):
    text = open(path).read()
    assert text.count(old) == count, (path, text.count(old), old)
    open(path, "w").write(text.replace(old, new))
BODY = '''
        for rows in [20_000u64, 300_000, 2_000_000] {
            let sql: String = SQL_OF;
            // The pages and digests that an engine's rows have.
            let page = |name: &str| format!(", '{name}', JSON('len', 4096, 'block', 65536, 'chain', '{0}', 'sha256', '{0}')", "ab".repeat(32));
            let pages = ["content_fingerprint", "tail_fingerprint", "prefix_digest"].map(page).concat();
            let sql = sql.replace("'mtime', ''", &format!("'mtime', '2026-01-01T00:00:00.000000000+00:00'{pages}"));
            STORE.execute_raw("CLEAR").await.unwrap();
            STORE.execute_raw(Box::leak(sql.into_boxed_str())).await.unwrap();
            for statistics in STATISTICS {
            if !statistics.is_empty() { STORE.execute_raw("ANALYZE batches").await.unwrap(); }
            let day = chrono::DateTime::parse_from_rfc3339("2020-01-01T00:00:00Z").unwrap();
            let mut none = Vec::new();
            for _ in 0..11 {
                let t = std::time::Instant::now();
                let answer = ASK.committed_over(SourceType::File, test_battery::LONG_PATH, 3, 0..10, ("2020-01-01T00:00:00.000000000+00:00", "")).await.unwrap();
                none.push(t.elapsed().as_secs_f64() * 1000.0);
                assert!(answer.found().is_empty());
            }
            none.sort_by(f64::total_cmp);
            println!("LEDGER{statistics}, {rows} rows: a file without a committed batch: {:.2} ms (median of 11, longest {:.2})", none[5], none[10]);
            for (what, inode) in [("the last one of the path", 2u64), ("the one before it", 1), ("a file that has none, to the end of the path", 3)] {
                let mut took = Vec::new();
                for _ in 0..3 {
                    let mut walk = vtop_state::path_walk::PathWalk::of_all_files();
                    let t = std::time::Instant::now();
                    let answer = walk.newest_of_file(&ASK, &SourceType::File, test_battery::LONG_PATH, inode, None).await.unwrap();
                    took.push(t.elapsed().as_secs_f64() * 1000.0);
                    assert_eq!(matches!(answer, vtop_state::Newest::Is(_)), inode != 3, "{answer:?}");
                }
                took.sort_by(f64::total_cmp);
                println!("LEDGER{statistics}, {rows} rows: the newest row of {what}: {:.2} ms (median of 3, longest {:.2})", took[1], took[2]);
            }
            for (what, at) in [("100 rows after it", rows - 100), ("half of the rows after it", rows / 2)] {
                let late = day + chrono::Duration::seconds(at as i64);
                let late = late.to_rfc3339_opts(chrono::SecondsFormat::Nanos, false);
                let range = at * 10..at * 10 + 10;
                let (mut new, mut old) = (Vec::new(), Vec::new());
                for n in 0..11 {
                    let t = std::time::Instant::now();
                    let answer = ASK.committed_over(SourceType::File, test_battery::LONG_PATH, 1, range.clone(), (&late, "history-0")).await.unwrap();
                    new.push(t.elapsed().as_secs_f64() * 1000.0);
                    assert_eq!(answer.found().len(), 1);
                    if rows > 1_000_000 && n > 0 { continue; }
                    let t = std::time::Instant::now();
                    let whole = WHOLE;
                    old.push(t.elapsed().as_secs_f64() * 1000.0);
                    assert_eq!(whole.1.len(), 1);
                }
                new.sort_by(f64::total_cmp);
                old.sort_by(f64::total_cmp);
                println!("LEDGER{statistics}, {rows} rows: a range with {what}: new {:.2} ms (median of 11, longest {:.2}), the whole path {:.2} ms (median of {})", new[5], new[10], old[old.len() / 2], old.len());
            }
            }
        }
'''
def body(**names):
    text = BODY
    for name, value in names.items(): text = text.replace(name, value)
    return text
put(S, "    /// Many histories, among them ones with gaps, overlaps,", '''    #[tokio::test]
    #[ignore = "a measurement"]
    async fn measure_committed_over() {
        let dir = tempfile::tempdir().unwrap();
        let store = SqliteStateStore::connect(&format!("sqlite://{}/ledger.db?mode=rwc", dir.path().display())).await.unwrap();
''' + body(JSON="json_object", STATISTICS='[""]', SQL_OF='test_battery::A_LONG_HISTORY_SQLITE.replace("20001", "@LAST@").replace("20000", &rows.to_string()).replace("@LAST@", &(rows + 1).to_string())', CLEAR="DELETE FROM batches", STORE="store", ASK="store", vtop_state="crate", LEDGER="SQLite", WHOLE="committed_over_from_the_whole_path(&store, (&SourceType::File, test_battery::LONG_PATH, 1), range.clone()).await") + '''    }

    /// Many histories, among them ones with gaps, overlaps,''')
text = open(P).read()
open(P, "w").write(text + '''
#[tokio::test]
#[ignore = "a measurement"]
async fn measure_committed_over() {
    use vtop_core::types::SourceType;
    PgStateStore::migrate(&std::env::var("VTOP_TEST_POSTGRES").unwrap()).await.unwrap();
    let admin = PgStateStore::connect(&std::env::var("VTOP_TEST_POSTGRES").unwrap()).await.unwrap();
''' + body(JSON="json_build_object", STATISTICS='["", " with statistics"]', SQL_OF='test_battery::a_long_history_postgres("history", rows)', CLEAR="DELETE FROM pg_statistic WHERE starelid::regclass::text LIKE '%batches%'; ALTER TABLE batches SET (autovacuum_enabled = false); TRUNCATE batches", STORE="admin", ASK="admin", LEDGER="PostgreSQL", WHOLE="admin.committed_over_from_the_whole_path(&SourceType::File, test_battery::LONG_PATH, 1, range.clone()).await.unwrap()") + "}\n")
