"""Puts the test of a second engine into the code of main: the other engine commits after the ledger was asked what is committed over the range."""
import sys
N, T = ("crates/vtop-cli/src/engine.rs", "crates/vtop-cli/src/engine/tests/source_matrix/owed.rs")
F1 = r"""/// Run `sql` on the ledger of `cfg`.
async fn on_the_ledger_of(cfg: &VtopConfig, sql: String) {
    let ledger = cfg.resolve_state_store().unwrap();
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
"""
F2 = r"""/// Two engines on one ledger, and the other one has a batch of the file under way
/// that it made before. It commits that batch when this start has looked for the
/// newest one of the file, and before it reads how far the file is archived. What
/// failed below that batch is archived once all the same: the start looks again
/// when it reads on above it.
#[tokio::test]
async fn a_batch_that_another_engine_commits_during_a_start_hides_no_range() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = rig(source, "owed-two-engines", 2).await;
        rig.leave_behind(APP, "failed", 2, "above", true).await;
        rotate(&rig.path(APP));
        for _ in 0..2 {
            rig.write(APP, "new", 1).await;
            rig.pass_unforced().await;
        }
        rig.pass_unforced().await;
        assert_eq!(rig.lines_lost().await, ["failed"], "{at}");
        // The batch above the failed one is the first that was committed.
        let mut rows = rig.rows().await;
        rows.retain(|row| row.state == BatchState::SourceCommitted);
        rows.sort_by(|a, b| (&a.created_at, &a.batch_id).cmp(&(&b.created_at, &b.batch_id)));
        let id = rows[0].batch_id.replace('\'', "''");
        assert!(start_position(&rows[0].progress_start) > 0, "{at}");
        rig.stop();
        on_the_ledger_of(&rig.cfg, format!(
            "UPDATE batches SET state = 'verified', owner = 'another-engine', \
                 lease_expires_at = '2999-01-01T00:00:00.000000000+00:00' WHERE batch_id = '{id}';"
        ))
        .await;
        let_in(&rig.path("app.log.1"));
        let mut engine = rig.new_engine().await;
        let ledger = FaultyLedger::install(&mut engine, &[]).await;
        let cfg = rig.cfg.clone();
        *ledger.before_floors.lock().await = Some(Box::pin(async move {
            let commit = "UPDATE batches SET state = 'source_committed' WHERE batch_id = ";
            on_the_ledger_of(&cfg, format!("{commit}'{id}';")).await;
        }));
        rig.recover(engine).await;
        let has_run = ledger.before_floors.lock().await.is_none();
        assert!(has_run, "{at}: not committed while the engine started");
        rig.settle().await;
        rig.assert_once(&at).await;
        assert_eq!(rig.refused(), 0, "{at}");
    }
}
"""
def sub(p, pairs):
    t = open(p).read()
    for a, b in pairs:
        if t.count(a) != 1: sys.exit(f"{p}: {t.count(a)} times: {a}")
        t = t.replace(a, b)
    open(p, "w").write(t)
sub(N, [
 ("        rows_over: std::sync::atomic::AtomicUsize,\n", "        rows_over: std::sync::atomic::AtomicUsize,\n        before_floors: tokio::sync::Mutex<Option<futures::future::BoxFuture<'static, ()>>>,\n"),
 ("                rows_over: Default::default(),\n", "                rows_over: Default::default(),\n                before_floors: Default::default(),\n"),
 ("""        ) -> Result<(), VtopError> {
            self.inner
                .for_each_committed_path(source_type, visit)
""", """        ) -> Result<(), VtopError> {
            if ASKED.with(|asked| asked.get()) {
                if let Some(change) = self.before_floors.lock().await.take() {
                    change.await;
                }
            }
            self.inner
                .for_each_committed_path(source_type, visit)
"""),
 ("            self.refuse(LedgerWrite::Over)?;\n", "            self.refuse(LedgerWrite::Over)?;\n            ASKED.with(|asked| asked.set(true));\n"),
 ("            let ledger = Arc::new(FaultyLedger {\n", "            ASKED.with(|asked| asked.set(false));\n            let ledger = Arc::new(FaultyLedger {\n"),
])
t = open(N).read()
t = t.replace("    impl FaultyLedger {\n", "    thread_local!(static ASKED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) });\n\n    impl FaultyLedger {\n", 1)
open(N, "w").write(t)
t = open(T).read()
if "fn on_the_ledger_of" not in t: t += "\n" + F1
open(T, "w").write(t + "\n" + F2)
