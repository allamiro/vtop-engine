import sys
p=sys.argv[1]+'/crates/vtop-cli/src/engine/tests/source_matrix/owed.rs'; s=open(p).read()
old=s[s.index("        // `execute_raw` takes literals; a test process is short."):s.index("        let after = open_rows(url).await;\n        let arrived")]
s=s.replace(old,"        self.on_the_ledger(sql).await;\n")
helper='''    /// Run `sql` on the ledger that the next engine opens.
    async fn on_the_ledger(&self, sql: String) {
        let ledger = self.cfg.resolve_state_store().unwrap();
        let url = ledger.expose_secret();
        // `execute_raw` takes literals; a test process is short.
        let sql: &'static str = Box::leak(sql.into_boxed_str());
        if ledger.is_postgres() {
            #[cfg(feature = "postgres")]
            {
                let on = vtop_state::PgStateStore::connect(url).await.unwrap();
                on.execute_raw(sql).await.unwrap();
            }
        } else {
            let on = vtop_state::SqliteStateStore::connect(url).await.unwrap();
            on.execute_raw(sql).await.unwrap();
        }
    }

    /// So many more committed batches at the path, of the file that has the
    /// newest one, and as new as that one. They hold what it holds.
    async fn crowd_the_path(&self, batches: usize) {
        let newest = "(SELECT batch_id FROM batches WHERE state = 'source_committed' \\
                       ORDER BY created_at DESC, batch_id DESC LIMIT 1)";
        self.on_the_ledger(format!(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {batches}) \\
             INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state, \\
                                  progress_start_json, progress_end_json, object_uri, \\
                                  object_sha256, created_at, updated_at) \\
             SELECT batch_id || '-crowd-' || i, tenant, source_type, source_name, format, \\
                    'batching', progress_start_json, progress_end_json, object_uri, \\
                    object_sha256, created_at, updated_at \\
               FROM batches, n WHERE batch_id = {newest}; \\
             UPDATE batches SET state = 'verified' WHERE batch_id LIKE '%-crowd-%'; \\
             UPDATE batches SET state = 'source_committed' WHERE batch_id LIKE '%-crowd-%';"
        ))
        .await;
    }

    /// The rows as v0.12 wrote them: its markers had no digest.
    async fn as_v0_12_wrote_them(&self) {
        let ledger = self.cfg.resolve_state_store().unwrap();
        let without = |column: &str| match ledger.is_postgres() {
            true => format!("{column} = ({column}::jsonb - 'prefix_digest')::text"),
            false => format!("{column} = json_remove({column}, '$.prefix_digest')"),
        };
        let (start, end) = (without("progress_start_json"), without("progress_end_json"));
        self.on_the_ledger(format!("UPDATE batches SET {start}, {end};"))
            .await;
    }

'''
a="    /// Start again, with the file open.\n    async fn restart(&mut self) {"
if a not in s:
    import re
    i=s.index("    async fn restart(&mut self) {"); i=s.rindex("\n    }\n",0,i)+7
    print(repr(s[i:i+80]))
    s=s[:i]+helper+s[i:]
else: s=s.replace(a,helper+a)
test='''
/// A range failed, later ones of its file are committed, the file was rotated,
/// and the new file at the path has more batches than the ledger looks through
/// for the newest one of a file. The range was archived nowhere. It is archived
/// once, by an engine that runs on and by the next start, also from the rows that
/// v0.12 left.
#[tokio::test]
async fn a_range_whose_file_was_rotated_long_ago_is_archived_once() {
    if no_mode_stops_us() {
        return;
    }
    let mut wrong = Vec::new();
    for source in [Source::File, Source::WholeFile] {
        for (starts, v0_12) in [(true, false), (true, true), (false, false)] {
            let mut rig = rig(source, "owed-crowded", 2).await;
            rig.leave_behind(APP, "failed", 2, "above", true).await;
            rotate(&rig.path(APP));
            for _ in 0..2 {
                rig.write(APP, "new", 1).await;
                rig.pass_unforced().await;
            }
            rig.pass_unforced().await;
            assert_eq!(rig.lines_lost().await, ["failed"], "{source:?}");
            if starts {
                rig.stop();
            }
            rig.crowd_the_path(10_001).await;
            if v0_12 {
                rig.as_v0_12_wrote_them().await;
            }
            let_in(&rig.path("app.log.1"));
            if starts {
                rig.start().await;
            }
            let until = Instant::now() + Duration::from_secs(20);
            while !rig.lines_lost().await.is_empty() && Instant::now() < until {
                let _ = rig.pass(false).await;
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            rig.settle().await;
            let lost = rig.lines_lost().await;
            let twice = rig.groups(|copies| copies > 1).await;
            let refused = rig.refused();
            if (lost.len(), twice.len(), refused) != (0, 0, 0) {
                wrong.push(format!(
                    "{source:?}, starts: {starts}, v0.12: {v0_12}: lost {lost:?}, twice \
                     {twice:?}, refused {refused}, named {:?}",
                    alarms(&rig)
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}
'''
s=s.rstrip('\n')+'\n'+test
open(p,'w').write(s)
