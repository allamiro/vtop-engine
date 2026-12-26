//! A row of the ledger that becomes unreadable while the engine runs: the other
//! files go on, no file is deleted that the row may be about, and the operator
//! is told once. The next start is refused, and with the row put right every
//! line is archived once.
//!
//! What a refused start says, for every source and both ledgers, is in
//! `tests/unreadable_ledger_rows.rs`.

use super::*;

const TOLD: &str = "event=\"ledger_row_unreadable\"";
const OLD: &str = "old.log";
const OTHER: &str = "other.log";

impl Rig {
    /// Run `sql` on the ledger, past the engine.
    pub(super) async fn sql(&self, sql: String) {
        let store = vtop_state::SqliteStateStore::connect(&self.ledger_url())
            .await
            .unwrap();
        // `execute_raw` takes literals; a test process is short.
        store
            .execute_raw(Box::leak(sql.into_boxed_str()))
            .await
            .unwrap();
    }

    fn ledger_url(&self) -> String {
        let ledger = self.cfg.resolve_state_store().unwrap();
        ledger.expose_secret().to_owned()
    }

    /// How many committed rows `name` has. Reads no other column, as a whole
    /// read of the ledger fails here.
    async fn committed_of(&self, name: &str) -> i64 {
        let pool = sqlx::SqlitePool::connect(&self.ledger_url()).await.unwrap();
        let rows = sqlx::query_scalar(
            "SELECT COUNT(*) FROM batches \
             WHERE state = 'source_committed' AND source_name = ?",
        )
        .bind(self.path(name).to_str().unwrap())
        .fetch_one(&pool)
        .await
        .unwrap();
        pool.close().await;
        rows
    }

    fn told(&self) -> Vec<String> {
        let mut lines = self.logs.lines();
        lines.retain(|line| line.contains(TOLD));
        lines
    }
}

#[tokio::test]
async fn a_row_that_becomes_unreadable_holds_up_no_other_file() {
    for source in [Source::File, Source::WholeFile, Source::SyslogSpool] {
        let deletes = source != Source::SyslogSpool;
        let mut rig = Rig::new(source, "unreadable-row", &[APP, OLD, OTHER], |cfg| {
            cfg.batching.max_records = 2;
        })
        .await;
        rig.write(OLD, "old", 2).await;
        rig.settle().await;
        rig.write(APP, "failed", 2).await;
        rig.fail_batches(1, None).await;
        rig.stop();
        // An engine deletes what it archived itself without a question, so the
        // file of a row it does not know is one of an earlier run.
        if let Some(file) = rig.cfg.sources.file.as_mut() {
            file.delete_after_commit = true;
            file.delete_quiet_seconds = 0;
            file.delete_without_open_check = true;
        }
        rig.start().await;

        let rows = rig.rows().await;
        let open = |row: &&BatchRecord| !row.state.is_terminal();
        let row = rows.iter().find(open).expect("the failed row").clone();
        let end = serde_json::to_string(&row.progress_end).unwrap();
        let set_end = |json: &str| {
            format!(
                "UPDATE batches SET progress_end_json = '{}' WHERE batch_id = '{}'",
                json.replace('\'', "''"),
                row.batch_id.replace('\'', "''")
            )
        };
        let counted = || counter_value("vtop_ledger_unreadable_rows_total", &[]);
        let before = counted();
        rig.sql(set_end(
            r#"{"source_type":"file","path":"written by hand"}"#,
        ))
        .await;
        rig.write(OTHER, "other", 2).await;
        let deadline = Instant::now() + Duration::from_secs(60);
        while rig.committed_of(OTHER).await == 0 || (deletes && rig.told().is_empty()) {
            let lines = rig.logs.lines().join("\n");
            assert!(Instant::now() < deadline, "{source:?}: {lines}");
            rig.pass_unforced().await;
            rig.settle().await;
        }
        // Often enough for whatever says it in every pass.
        for _ in 0..5 {
            rig.settle().await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let told = rig.told();
        // A spool is not deleted, so nothing has to ask about its open rows: its
        // round shows only that the run goes on. What a start says of a spool's
        // committed row is in `tests/unreadable_ledger_rows.rs`.
        assert!(told.len() <= 1, "{source:?}: {}", told.join("\n"));
        if deletes {
            assert!(told[0].contains("ERROR"), "{}", told[0]);
            for part in ["batches", "progress_end_json", row.batch_id.as_str()] {
                assert!(told[0].contains(part), "no {part}: {}", told[0]);
            }
            assert!(!told[0].contains("written by hand"), "{}", told[0]);
            assert!(counted() > before, "{source:?}: not counted");
        }
        assert!(rig.path(OLD).exists(), "{source:?}: deleted unasked");
        rig.stop();

        for start in 1..=2 {
            let mut engine = Box::pin(Engine::new(
                rig.cfg.clone(),
                StreamsConfig { streams: vec![] },
            ))
            .await
            .unwrap();
            engine.backend = rig.store.clone();
            let refused = Box::pin(engine.recover()).await.unwrap_err().to_string();
            let named = format!("ledger row {} cannot be read", row.batch_id);
            assert!(
                refused.contains(&named),
                "{source:?}, start {start}: {refused}"
            );
        }
        assert!(rig.path(OLD).exists(), "{source:?}: deleted by a start");

        rig.sql(set_end(&end)).await;
        rig.start().await;
        rig.settle().await;
        let deadline = Instant::now() + Duration::from_secs(60);
        while deletes && rig.path(OLD).exists() {
            let lines = rig.logs.lines().join("\n");
            assert!(Instant::now() < deadline, "{source:?}: it stays: {lines}");
            rig.settle().await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let none = Vec::<String>::new();
        assert_eq!(rig.lines_lost().await, none, "{source:?}: lost");
        let twice = rig.groups(|copies| copies > 1).await;
        assert_eq!(twice, none, "{source:?}: archived twice");
    }
}
