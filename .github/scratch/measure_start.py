"""Add a measurement to the engine's tests: starts on a ledger with 2,000,000 rows of one path. With "postgres"
the rigs get a PostgreSQL database (table_on_postgres.py was run before)."""
import os
p = "crates/vtop-cli/src/engine/tests/source_matrix/owed.rs"
s = open(p).read()
s += '''
async fn raw(ledger: &vtop_core::config::ResolvedStateStore, sql: String) {
    let sql: &'static str = Box::leak(sql.into_boxed_str());
    let url = ledger.expose_secret();
    if ledger.is_postgres() {
        #[cfg(feature = "postgres")]
        vtop_state::PgStateStore::connect(url).await.unwrap().execute_raw(sql).await.unwrap();
    } else {
        vtop_state::SqliteStateStore::connect(url).await.unwrap().execute_raw(sql).await.unwrap();
    }
}

/// What PostgreSQL would do in the background at some time, done before the clock starts.
async fn at_rest(ledger: &vtop_core::config::ResolvedStateStore) {
    if ledger.is_postgres() {
        raw(ledger, "VACUUM ANALYZE batches".to_owned()).await;
        raw(ledger, "CHECKPOINT".to_owned()).await;
    }
}

#[tokio::test]
#[ignore = "a measurement"]
async fn measure_a_start_on_a_long_path() {
    let rows: u64 = std::env::var("LONG_ROWS").unwrap().parse().unwrap();
    let mut rig = rig(Source::File, "owed-measured", 100_000).await;
    std::fs::write(rig.path(APP), "aaaaaaaaa\\n".repeat(10_000)).unwrap();
    rig.settle().await;
    let template = rig.rows().await.remove(0);
    assert_eq!(rig.committed_ranges().await, [(0, 100_000)]);
    rig.stop();
    std::fs::write(rig.path(APP), "aaaaaaaaa\\n".repeat(rows as usize)).unwrap();
    // A new file would be another one: written in place.
    let ledger = rig.cfg.resolve_state_store().unwrap();
    let postgres = ledger.is_postgres();
    let name = if postgres { "PostgreSQL" } else { "SQLite" };
    let marker = |marker: &ProgressMarker, from: u64, to: u64| {
        let mut marker = marker.clone().with_prefix_digest(None);
        let ProgressMarker::File { start_byte, end_byte, .. } = &mut marker else { panic!() };
        (*start_byte, *end_byte) = (from, to);
        let json = serde_json::to_string(&marker).unwrap().replace('\\'', "\\'\\'");
        format!("replace(replace('{json}', '777777771', CAST((i - 1) * 10 AS TEXT)), '777777772', CAST(i * 10 AS TEXT))")
    };
    let (start, end) = (marker(&template.progress_start, 777_777_771, 777_777_771), marker(&template.progress_end, 777_777_771, 777_777_772));
    let at = |second: &str| if postgres {
        format!("to_char(timestamp '2020-01-01' + ({second}) * interval '1 second', 'YYYY-MM-DD\\"T\\"HH24:MI:SS')")
    } else {
        format!("strftime('%Y-%m-%dT%H:%M:%S', '2020-01-01', ({second}) || ' seconds')")
    };
    let source_name = template.source_name.replace('\\'', "\\'\\'");
    // The rows `which` of the numbers 1..=rows.
    let insert = |id: &str, which: &str, second: &str, fraction: &str| {
        let written = format!("{} || '.{fraction}+00:00'", at(second));
        format!("WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {rows}) \\
            INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state, progress_start_json, progress_end_json, created_at, updated_at) \\
            SELECT '{id}-' || i, '{tenant}', 'file', '{source_name}', '{format}', 'batching', {start}, {end}, {written}, {written} FROM n WHERE {which};",
            tenant = template.tenant, format = template.format.extension())
    };
    let mut sql = insert("long", "i > 0", "i", "000000000");
    sql += "UPDATE batches SET state = 'verified' WHERE batch_id LIKE 'long-%';";
    sql += "UPDATE batches SET state = 'source_committed' WHERE batch_id LIKE 'long-%';";
    sql += &format!("DELETE FROM batches WHERE batch_id = '{}';", template.batch_id);
    raw(&ledger, sql).await;
    at_rest(&ledger).await;
    println!("START {name}: {rows} rows");
    let cases = std::env::var("FAILED").unwrap();
    for case in cases.split(',') {
        let (what, failed) = case.split_once(':').unwrap();
        let (what, failed): (&str, u64) = (if what == "yes" { "archived since" } else { "not archived" }, failed.parse().unwrap());
        if failed > 0 {
            let every = rows / failed;
            let offset = every / 2 + failed % 7 + if what == "not archived" { 11 } else { 0 };
            let which = format!("i % {every} = {offset}");
            let mut sql = insert(&format!("{}-{failed}", what.replace(' ', "-")), &which, "i - 1", "500000000");
            sql += "UPDATE batches SET state = 'failed' WHERE state = 'batching';";
            if what == "not archived" {
                sql += &format!("DELETE FROM batches WHERE batch_id IN (WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {rows}) SELECT 'long-' || i FROM n WHERE {which});");
            }
            raw(&ledger, sql).await;
            at_rest(&ledger).await;
        }
        let began = Instant::now();
        let mut engine = rig.new_engine().await;
        let made = began.elapsed();
        Box::pin(engine.recover()).await.unwrap();
        let recovered = began.elapsed() - made;
        let left = engine.store.list_incomplete_batches().await.unwrap().len();
        let owed = engine.ranges_owed(&SourceType::File);
        println!("START {name}, {rows} rows: {failed} failed rows, {what}: opened in {:.2} s, recovered in {:.2} s; {left} rows open after it, {owed} ranges owed", made.as_secs_f64(), recovered.as_secs_f64());
        drop(engine);
        let not_known = times(&rig, "is archived is not known");
        println!("START {name}: lines `not known` so far: {not_known}");
    }
}
'''
s += '''
/// 10,000 files with one line of 5,000 bytes each: a start with nothing failed, and one with each range failed and missing.
#[tokio::test]
#[ignore = "a measurement"]
async fn measure_a_start_with_many_files() {
    const FILES: usize = 10_000;
    let mut rig = Rig::new(Source::File, "owed-many-files", &["*.log"], |cfg| cfg.batching.max_records = 1).await;
    for n in 0..FILES {
        std::fs::write(rig.path(&format!("many-{n}.log")), format!("{n:05} {}\\n", "x".repeat(4_993))).unwrap();
    }
    let began = Instant::now();
    loop {
        rig.settle().await;
        let committed = rig.rows().await.iter().filter(|row| row.state == BatchState::SourceCommitted).count();
        if committed == FILES { break; }
        assert!(began.elapsed() < Duration::from_secs(1_800), "{committed} files are archived");
    }
    rig.stop();
    let ledger = rig.cfg.resolve_state_store().unwrap();
    let name = if ledger.is_postgres() { "PostgreSQL" } else { "SQLite" };
    for what in ["nothing failed", "nothing failed", "each range failed, and is missing"] {
        if what.starts_with("each") {
            raw(&ledger, "INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state, progress_start_json, progress_end_json, created_at, updated_at) \\
                SELECT 'failed-' || batch_id, tenant, source_type, source_name, format, 'batching', progress_start_json, progress_end_json, created_at, updated_at FROM batches; \\
                DELETE FROM batches WHERE state = 'source_committed'; UPDATE batches SET state = 'failed' WHERE state = 'batching';".to_owned()).await;
        }
        at_rest(&ledger).await;
        let began = Instant::now();
        let mut engine = rig.new_engine().await;
        let made = began.elapsed();
        Box::pin(engine.recover()).await.unwrap();
        let recovered = began.elapsed() - made;
        let left = engine.store.list_incomplete_batches().await.unwrap().len();
        println!("START {name}, {FILES} files, {what}: opened in {:.2} s, recovered in {:.2} s; {left} rows open after it, {} ranges owed", made.as_secs_f64(), recovered.as_secs_f64(), engine.ranges_owed(&SourceType::File));
    }
}
'''
open(p, "w").write(s)

p = "crates/vtop-cli/src/engine.rs"
s = open(p).read()
def once(a, b):
    global s
    if a not in s and os.environ.get("BASE"): return  # the code without the change
    assert s.count(a) == 1, (s.count(a), a)
    s = s.replace(a, b)
once("        for (window, first) in &missing_above {\n", "        let looked = std::time::Instant::now();\n        for (window, first) in &missing_above {\n")
once("        self.owed.forget_the_walks();\n        self.list_names_once(false);\n", """        println!("START the look where each source reads on: {} ranges, {:.1} ms", missing_above.len(), looked.elapsed().as_secs_f64() * 1e3);
        self.owed.forget_the_walks();
        self.list_names_once(false);
""")
open(p, "w").write(s)
