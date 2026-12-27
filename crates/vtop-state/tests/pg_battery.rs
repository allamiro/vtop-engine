//! The Postgres backend must pass the SAME behavioural contract as SQLite, its
//! database-level invariant trigger must reject a bypass, and its runtime role
//! must work without any DDL/table-owner privileges.
//!
//! Runs only when `VTOP_TEST_POSTGRES` points at a reachable Postgres (the CI
//! `postgres backend (battery)` job sets it; locally, point it at a throwaway
//! container). Without it the test skips rather than fails, so a plain
//! `cargo test` on a dev box needs no database.
//!
//! Uses only `PgStateStore`'s (feature-gated) API — no direct `sqlx` dependency
//! — so the Postgres driver compiles only with `--features postgres`, never in
//! the default SQLite-only test build.
//!
//! Build with `--features postgres,test-support`.

use tracing::instrument::WithSubscriber;

/// The migration SQL as `vtopctl migrate` applies it, to run it raw.
const MIGRATION_SQL: &str = include_str!("../migrations/postgres/0001_state_store.sql");
use vtop_state::pg_store::PgStateStore;

/// Log lines captured as JSON, to assert the messages an operator reads.
#[derive(Clone, Default)]
struct Captured(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

impl Captured {
    fn subscriber(&self) -> impl tracing::Subscriber + Send + Sync {
        tracing_subscriber::fmt()
            .json()
            .with_max_level(tracing::Level::INFO)
            .with_writer(self.clone())
            .finish()
    }
    fn text(&self) -> String {
        String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
    }
}

impl std::io::Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Captured {
    type Writer = Captured;
    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}
use vtop_state::test_battery;
use vtop_state::StateStore;

#[tokio::test]
async fn postgres_backend_passes_battery_and_enforces_invariant_at_db() {
    let Ok(migrator_conn) = std::env::var("VTOP_TEST_POSTGRES") else {
        eprintln!("VTOP_TEST_POSTGRES not set; skipping the Postgres backend test");
        return;
    };
    let runtime_conn = std::env::var("VTOP_TEST_POSTGRES_RUNTIME").expect(
        "VTOP_TEST_POSTGRES_RUNTIME must name the narrow runtime role when the Postgres test runs",
    );

    // ---- 1. Runtime startup never repairs or creates a schema ----
    PgStateStore::migrate(&migrator_conn).await.unwrap();
    let admin = PgStateStore::connect(&migrator_conn).await.unwrap();
    admin
        .execute_raw(
            "DROP TABLE batches CASCADE; \
             DROP FUNCTION IF EXISTS vtop_enforce_commit_after_verify() CASCADE;",
        )
        .await
        .unwrap();
    // A refusal is told apart from an outage, which a reader waits out: no
    // such table, no such database, and a login that is refused.
    let missing = admin.batches_by_ids(&["any".to_owned()]).await.unwrap_err();
    let mut refusals = vec![missing];
    // The last two only of a server on this machine. In front of a managed
    // one there may be a pooler, which refuses with codes of its own, and a
    // service may lock a login that is wrong too often.
    let (address, query) = migrator_conn.split_once('?').map_or(
        (migrator_conn.as_str(), String::new()),
        |(address, query)| (address, format!("?{query}")),
    );
    if let Some((login, database)) = address.split_once("@localhost:5432/") {
        let (user, _) = login.rsplit_once(':').unwrap();
        for elsewhere in [
            format!("{login}@localhost:5432/vtop_no_such_database{query}"),
            format!("{user}:not-the-password@localhost:5432/{database}{query}"),
        ] {
            refusals.push(match PgStateStore::connect(&elsewhere).await {
                Ok(_) => panic!("connected to a database that must refuse"),
                Err(refusal) => refusal,
            });
        }
    } else {
        eprintln!("not a local server; skipping the refused login and the missing database");
    }
    for refusal in refusals {
        assert!(
            matches!(refusal, vtop_core::errors::VtopError::StateRefused(_)),
            "{refusal:?}"
        );
        assert!(refusal.to_string().starts_with("state store error: "));
    }
    let err = match PgStateStore::connect(&migrator_conn).await {
        Ok(_) => panic!("runtime connect must not create a missing schema"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("vtopctl migrate"),
        "missing schema must give migration guidance: {err}"
    );

    // #694: a schema without the audit table is not runtime-ready either,
    // and the refusal names the table, so the operator knows which release's
    // migration has not run. Owned by the migration identity, the table can
    // be dropped by it.
    PgStateStore::migrate(&migrator_conn).await.unwrap();
    let admin = PgStateStore::connect(&migrator_conn).await.unwrap();
    admin.execute_raw("DROP TABLE audit_events").await.unwrap();
    let err = match PgStateStore::connect(&migrator_conn).await {
        Ok(_) => panic!("runtime connect must refuse a schema without audit_events"),
        Err(err) => err.to_string(),
    };
    assert!(
        err.contains("audit_events") && err.contains("vtopctl migrate"),
        "a missing audit table must be named, with migration guidance: {err}"
    );

    // A table without the database invariant is also not runtime-ready.
    PgStateStore::migrate(&migrator_conn).await.unwrap();
    let admin = PgStateStore::connect(&migrator_conn).await.unwrap();
    admin
        .execute_raw("DROP TRIGGER trg_commit_after_verify ON batches")
        .await
        .unwrap();
    let err = match PgStateStore::connect(&migrator_conn).await {
        Ok(_) => panic!("runtime connect must reject a missing invariant trigger"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("vtopctl migrate"),
        "missing trigger must give migration guidance: {err}"
    );

    // #567: a state CHECK without SUPERSEDED is not runtime-ready either, even
    // under the current schema marker: the first retirement would fail
    // at runtime. `vtopctl migrate` widens the CHECK in place, keeping the
    // rows, and a second run leaves the constraint alone.
    PgStateStore::migrate(&migrator_conn).await.unwrap();
    let admin = PgStateStore::connect(&migrator_conn).await.unwrap();
    admin
        .execute_raw(
            "TRUNCATE batches; \
             INSERT INTO batches \
             (batch_id, tenant, source_type, source_name, format, state, \
              progress_start_json, progress_end_json, created_at, updated_at) \
             VALUES ('pre-567','default','kafka','app','cef','batching','{}','{}','t','t'); \
             ALTER TABLE batches DROP CONSTRAINT state_enum; \
             ALTER TABLE batches ADD CONSTRAINT state_enum CHECK (state IN ( \
                 'discovered','batching','sealed','compressed','checksummed', \
                 'object_uploaded','manifest_uploaded','verified','source_committed', \
                 'failed','replay_required'));",
        )
        .await
        .unwrap();
    let err = match PgStateStore::connect(&migrator_conn).await {
        Ok(_) => panic!("runtime connect must reject a state CHECK without 'superseded'"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("vtopctl migrate"),
        "a pre-#567 state CHECK must give migration guidance: {err}"
    );
    PgStateStore::migrate(&migrator_conn).await.unwrap();
    let admin = PgStateStore::connect(&migrator_conn)
        .await
        .expect("migrate widens the state CHECK");
    admin
        .execute_raw(
            "DROP TABLE IF EXISTS vtop_test_state_enum; \
             CREATE TABLE vtop_test_state_enum AS \
               SELECT oid FROM pg_catalog.pg_constraint \
               WHERE conrelid = 'batches'::regclass AND conname = 'state_enum'; \
             UPDATE batches SET state = 'superseded' WHERE batch_id = 'pre-567'; \
             DO $chk$ BEGIN \
               IF (SELECT state FROM batches WHERE batch_id = 'pre-567') IS DISTINCT FROM 'superseded' THEN \
                 RAISE EXCEPTION 'the migration lost the row, or the CHECK refused superseded'; \
               END IF; \
             END $chk$;",
        )
        .await
        .unwrap();
    let err = admin
        .execute_raw("UPDATE batches SET state = 'not-a-state' WHERE batch_id = 'pre-567'")
        .await
        .expect_err("the widened CHECK still refuses an unknown state");
    assert!(
        err.to_string().contains("state_enum"),
        "expected the state CHECK to refuse it, got: {err}"
    );
    PgStateStore::migrate(&migrator_conn).await.unwrap();
    admin
        .execute_raw(
            "DO $chk$ BEGIN \
               IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint c \
                              JOIN vtop_test_state_enum t ON t.oid = c.oid \
                              WHERE c.conname = 'state_enum') THEN \
                 RAISE EXCEPTION 'a second migrate replaced a CHECK that already admits superseded'; \
               END IF; \
             END $chk$; \
             DROP TABLE vtop_test_state_enum;",
        )
        .await
        .unwrap();

    // #664: a schema from before the verification class lacks its column,
    // and holds rows in every state a ledger has. Startup names every column
    // it reads, so it refuses the schema with the migrate guidance, naming
    // the column; `vtopctl migrate` adds the column, says how many rows it
    // left without a class, and every row reads back as it was, with no class
    // (unknown), as SQLite reads one.
    PgStateStore::migrate(&migrator_conn).await.unwrap();
    let admin = PgStateStore::connect(&migrator_conn).await.unwrap();
    admin
        .execute_raw(
            "TRUNCATE batches; \
             INSERT INTO batches \
             (batch_id, tenant, source_type, source_name, format, state, \
              progress_start_json, progress_end_json, created_at, updated_at) \
             SELECT id, 'default', 'kafka', 'app', 'cef', 'batching', \
              '{\"source_type\":\"kafka\",\"topic\":\"app\",\"partition\":0,\"start_offset\":0,\"end_offset\":1,\"consumer_group\":\"g\"}', \
              '{\"source_type\":\"kafka\",\"topic\":\"app\",\"partition\":0,\"start_offset\":0,\"end_offset\":1,\"consumer_group\":\"g\"}', \
              't', 't' \
             FROM unnest(ARRAY['pre-664','pre-664-committed','pre-664-failed','pre-664-batching']) AS id; \
             UPDATE batches SET state = 'verified' WHERE batch_id IN ('pre-664', 'pre-664-committed'); \
             UPDATE batches SET state = 'source_committed' WHERE batch_id = 'pre-664-committed'; \
             UPDATE batches SET state = 'failed', error_message = 'upload failed' WHERE batch_id = 'pre-664-failed'; \
             ALTER TABLE batches DROP COLUMN verification_class;",
        )
        .await
        .unwrap();
    let err = match PgStateStore::connect(&migrator_conn).await {
        Ok(_) => panic!("runtime connect must reject a schema without verification_class"),
        Err(err) => err.to_string(),
    };
    assert!(
        err.contains("vtopctl migrate") && err.contains("verification_class"),
        "a pre-#664 schema must give migration guidance naming the column: {err}"
    );
    let logs = Captured::default();
    PgStateStore::migrate(&migrator_conn)
        .with_subscriber(logs.subscriber())
        .await
        .unwrap();
    assert!(
        logs.text()
            .contains("added the verification_class column; 4 existing rows left NULL"),
        "the migration must say what it did to the existing rows: {}",
        logs.text()
    );
    let admin = PgStateStore::connect(&migrator_conn)
        .await
        .expect("migrate adds the verification_class column");
    use vtop_core::state_machine::BatchState;
    for (id, state) in [
        ("pre-664", BatchState::Verified),
        ("pre-664-committed", BatchState::SourceCommitted),
        ("pre-664-failed", BatchState::Failed),
        ("pre-664-batching", BatchState::Batching),
    ] {
        let legacy = admin.get_batch(id).await.unwrap().unwrap();
        assert_eq!(
            (legacy.state, legacy.verification_class),
            (state, None),
            "{id}: a row written before #664 keeps its state and has no class"
        );
    }
    // A second migrate adds nothing and says nothing.
    let logs = Captured::default();
    PgStateStore::migrate(&migrator_conn)
        .with_subscriber(logs.subscriber())
        .await
        .unwrap();
    assert!(!logs.text().contains("added the verification_class column"));
    // A value this build does not know (a newer release's) reads as unknown,
    // not as an error and not as either class.
    admin
        .execute_raw("UPDATE batches SET verification_class = 'quantum' WHERE batch_id = 'pre-664'")
        .await
        .unwrap();
    let newer = admin.get_batch("pre-664").await.unwrap().unwrap();
    assert_eq!(newer.verification_class, None);

    // #626: a schema from before the seal instant (v0.9.0's) lacks its
    // column. Startup refuses it with the migrate guidance, naming the
    // column; `vtopctl migrate` adds it, says how many rows it left without
    // one, and every row reads back as it was, with none. The marker is not
    // raised: a v0.9.0 engine keeps running against the migrated schema.
    admin
        .execute_raw("ALTER TABLE batches DROP COLUMN sealed_at;")
        .await
        .unwrap();
    let err = match PgStateStore::connect(&migrator_conn).await {
        Ok(_) => panic!("runtime connect must reject a schema without sealed_at"),
        Err(err) => err.to_string(),
    };
    assert!(
        err.contains("vtopctl migrate") && err.contains("sealed_at"),
        "a pre-#626 schema must give migration guidance naming the column: {err}"
    );
    let logs = Captured::default();
    PgStateStore::migrate(&migrator_conn)
        .with_subscriber(logs.subscriber())
        .await
        .unwrap();
    assert!(
        logs.text()
            .contains("added the sealed_at column; 4 existing rows left NULL"),
        "the migration must say what it did to the existing rows: {}",
        logs.text()
    );
    assert!(
        !logs.text().contains("added the verification_class column"),
        "only the column that was missing is reported: {}",
        logs.text()
    );
    let admin = PgStateStore::connect(&migrator_conn)
        .await
        .expect("migrate adds the sealed_at column");
    for id in [
        "pre-664",
        "pre-664-committed",
        "pre-664-failed",
        "pre-664-batching",
    ] {
        let legacy = admin.get_batch(id).await.unwrap().unwrap();
        assert_eq!(legacy.sealed_at, None, "{id}: no seal instant was recorded");
    }
    let logs = Captured::default();
    PgStateStore::migrate(&migrator_conn)
        .with_subscriber(logs.subscriber())
        .await
        .unwrap();
    assert!(!logs.text().contains("added the sealed_at column"));

    // #664: a schema a NEWER release migrated - its marker above the newest
    // this release reads - is refused, by startup and by this release's
    // migrate (which would install its older trigger over it), with the
    // marker and the versions this release reads in the message. Nothing is
    // changed: the newer body is still there afterwards.
    admin
        .execute_raw(
            "CREATE OR REPLACE FUNCTION vtop_enforce_commit_after_verify() RETURNS trigger AS $fn$
-- vtop-state-schema 4
BEGIN
    RETURN NEW;
END;
$fn$ LANGUAGE plpgsql; \
             ALTER TABLE batches DROP COLUMN verification_class;",
        )
        .await
        .unwrap();
    // The newer release also dropped a column this one names (review): the
    // refusal must still be the newer-schema one. Sending the operator to
    // `vtopctl migrate`, which then refuses, sends them the wrong way first.
    for (what, refused) in [
        (
            "startup",
            PgStateStore::connect(&migrator_conn)
                .await
                .err()
                .map(|e| e.to_string()),
        ),
        (
            "migrate",
            PgStateStore::migrate(&migrator_conn)
                .await
                .err()
                .map(|e| e.to_string()),
        ),
    ] {
        let refused = refused.unwrap_or_else(|| panic!("{what} accepted a newer schema marker"));
        for part in [
            "schema marker 4",
            "-- vtop-state-schema 4",
            "minimum 3",
            "newest 3",
            "newer release",
        ] {
            assert!(
                refused.contains(part),
                "{what}: {part:?} missing from: {refused}"
            );
        }
    }
    // The migration's own guard (review): the SQL refuses a newer marker in
    // its transaction, under an advisory lock, so a run that slips past the
    // pre-check - an older migrate racing a newer one, or the SQL applied by
    // an external migration system - still cannot overwrite the newer body.
    let err = admin
        .execute_raw(MIGRATION_SQL)
        .await
        .expect_err("the migration SQL must refuse a newer marker by itself");
    assert!(
        err.to_string().contains("vtop-state-schema 4") && err.to_string().contains("newer"),
        "the migration SQL's own refusal must name the marker: {err}"
    );
    admin
        .execute_raw(
            "DO $chk$ BEGIN \
               IF (SELECT prosrc FROM pg_catalog.pg_proc WHERE proname = 'vtop_enforce_commit_after_verify') \
                  NOT LIKE '%vtop-state-schema 4%' THEN \
                 RAISE EXCEPTION 'the refused migrate replaced the newer trigger body'; \
               END IF; \
             END $chk$; \
             DROP FUNCTION vtop_enforce_commit_after_verify() CASCADE;",
        )
        .await
        .unwrap();
    PgStateStore::migrate(&migrator_conn).await.unwrap();

    // Nor is a trigger that exists by name but whose function body has no
    // current schema marker, or one a restore left disabled. The old body is
    // the trigger function as released before #625 (no marker):
    // - restored from an old archive: the function dropped and recreated;
    // - installed by an older release's `vtopctl migrate`: CREATE OR REPLACE
    //   over the current function. A marker kept in a COMMENT ON FUNCTION
    //   survived this, which is why the marker lives in the body.
    macro_rules! pre_625_function {
        () => {
            " FUNCTION vtop_enforce_commit_after_verify() RETURNS trigger AS $fn$ \
             BEGIN \
                 IF NEW.state = 'source_committed' THEN \
                     IF TG_OP = 'INSERT' THEN \
                         RAISE EXCEPTION 'commit before verified: batch % inserted directly as source_committed', NEW.batch_id \
                             USING ERRCODE = 'check_violation'; \
                     ELSIF OLD.state <> 'verified' THEN \
                         RAISE EXCEPTION 'commit before verified: batch % is %', OLD.batch_id, OLD.state \
                             USING ERRCODE = 'check_violation'; \
                     END IF; \
                 END IF; \
                 RETURN NEW; \
             END; \
             $fn$ LANGUAGE plpgsql;"
        };
    }
    for (setup, what) in [
        (
            concat!(
                "DROP FUNCTION vtop_enforce_commit_after_verify() CASCADE; CREATE",
                pre_625_function!(),
                " CREATE TRIGGER trg_commit_after_verify BEFORE INSERT OR UPDATE ON batches \
                     FOR EACH ROW EXECUTE FUNCTION vtop_enforce_commit_after_verify();"
            ),
            "a pre-#625 function restored from an old archive",
        ),
        (
            concat!("CREATE OR REPLACE", pre_625_function!()),
            "a pre-#625 function installed over the current one by an older migrate",
        ),
        (
            "ALTER TABLE batches DISABLE TRIGGER trg_commit_after_verify",
            "a disabled trigger",
        ),
    ] {
        PgStateStore::migrate(&migrator_conn).await.unwrap();
        let admin = PgStateStore::connect(&migrator_conn).await.unwrap();
        admin.execute_raw(setup).await.unwrap();
        let err = match PgStateStore::connect(&migrator_conn).await {
            Ok(_) => panic!("runtime connect must reject {what}"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("vtopctl migrate"),
            "{what} must give migration guidance: {err}"
        );
    }
    // `vtopctl migrate` repairs each: it installs the marked function and
    // re-creates the trigger enabled.
    PgStateStore::migrate(&migrator_conn).await.unwrap();
    PgStateStore::connect(&migrator_conn)
        .await
        .expect("the current schema must pass startup");

    // #567: the other half of the marker/CHECK pair. The release between #625
    // and #567 installs its marker-2 body with CREATE OR REPLACE and leaves
    // the state CHECK alone, so a re-run of ITS migrate leaves the widened
    // CHECK under an older marker. Refused all the same (the reverse, a
    // current marker over an old CHECK, is refused above).
    PgStateStore::migrate(&migrator_conn).await.unwrap();
    let admin = PgStateStore::connect(&migrator_conn).await.unwrap();
    admin
        .execute_raw(
            "CREATE OR REPLACE FUNCTION vtop_enforce_commit_after_verify() RETURNS trigger AS $fn$
-- vtop-state-schema 2
BEGIN
    IF NEW.state = 'source_committed' THEN
        IF TG_OP = 'INSERT' THEN
            RAISE EXCEPTION 'commit before verified: batch % inserted directly as source_committed', NEW.batch_id
                USING ERRCODE = 'check_violation';
        ELSIF OLD.state <> 'verified' THEN
            RAISE EXCEPTION 'commit before verified: batch % is %', OLD.batch_id, OLD.state
                USING ERRCODE = 'check_violation';
        END IF;
    END IF;
    IF TG_OP = 'INSERT' AND NEW.state <> 'batching' THEN
        RAISE EXCEPTION 'batch % must be inserted as batching, not %', NEW.batch_id, NEW.state
            USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END;
$fn$ LANGUAGE plpgsql;",
        )
        .await
        .unwrap();
    let err = match PgStateStore::connect(&migrator_conn).await {
        Ok(_) => panic!("runtime connect must reject a marker-2 body over the widened CHECK"),
        Err(err) => err,
    };
    assert!(
        err.to_string().contains("vtopctl migrate"),
        "a marker-2 body must give migration guidance: {err}"
    );
    PgStateStore::migrate(&migrator_conn).await.unwrap();
    PgStateStore::connect(&migrator_conn)
        .await
        .expect("migrate restores the marker-3 body");

    // The deployment identity applies DDL once, then creates a deliberately
    // narrow role. PostgreSQL's default PUBLIC schema privileges are revoked so
    // the test does not accidentally pass through an implicit grant.
    PgStateStore::migrate(&migrator_conn).await.unwrap();
    let admin = PgStateStore::connect(&migrator_conn).await.unwrap();
    admin
        .execute_raw(
            "TRUNCATE batches; \
             REVOKE CREATE ON SCHEMA public FROM PUBLIC; \
             DO $role$ BEGIN \
               IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'vtop_runtime_test') THEN \
                 CREATE ROLE vtop_runtime_test LOGIN PASSWORD 'vtop-runtime-test'; \
               END IF; \
             END $role$; \
             ALTER ROLE vtop_runtime_test LOGIN PASSWORD 'vtop-runtime-test'; \
             REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM vtop_runtime_test; \
             REVOKE CREATE ON SCHEMA public FROM vtop_runtime_test; \
             GRANT USAGE ON SCHEMA public TO vtop_runtime_test; \
             GRANT SELECT, INSERT, UPDATE ON TABLE batches TO vtop_runtime_test; \
             GRANT SELECT, INSERT ON TABLE audit_events TO vtop_runtime_test; \
             GRANT USAGE ON SEQUENCE audit_events_seq_seq TO vtop_runtime_test;",
        )
        .await
        .unwrap();

    let store = PgStateStore::connect(&runtime_conn)
        .await
        .expect("the DML-only runtime identity must pass schema readiness");

    // Prove this is genuinely a non-owner, non-DDL identity. These statements
    // are harmless even if a broken grant lets one through; the unique names
    // and WHERE FALSE avoid modifying ledger data.
    for (sql, operation) in [
        (
            "CREATE TABLE vtop_runtime_must_not_create (id INT)",
            "CREATE",
        ),
        (
            "ALTER TABLE batches ADD COLUMN vtop_runtime_must_not_alter TEXT",
            "ALTER",
        ),
        ("DELETE FROM batches WHERE FALSE", "DELETE"),
        ("TRUNCATE batches", "TRUNCATE"),
        // #694: the runtime role appends audit rows and can change none.
        (
            "UPDATE audit_events SET outcome = 'success' WHERE FALSE",
            "UPDATE audit",
        ),
        ("DELETE FROM audit_events WHERE FALSE", "DELETE audit"),
        ("TRUNCATE audit_events", "TRUNCATE audit"),
    ] {
        let err = match store.execute_raw(sql).await {
            Ok(()) => panic!("runtime identity unexpectedly gained {operation}"),
            Err(err) => err,
        };
        assert!(
            err.to_string().contains("permission denied")
                || err.to_string().contains("must be owner"),
            "expected {operation} to be denied, got: {err}"
        );
    }
    PgStateStore::migrate(&runtime_conn)
        .await
        .expect_err("the runtime identity must not be able to run migrations");

    // ---- 2. Same behavioural contract as every backend, using DML only ----
    test_battery::run_all(&store).await;
    // The audit table (#694), as the runtime role writes it.
    test_battery::run_audit_battery(&store).await;

    // Append only as a database property, not only a grant: a role that is
    // GRANTED update and delete on the table (as a maintenance role granted
    // DELETE for prune-ledger might be) is still refused by the trigger.
    admin
        .execute_raw("GRANT UPDATE, DELETE, TRUNCATE ON TABLE audit_events TO vtop_runtime_test")
        .await
        .unwrap();
    for (sql, operation) in [
        ("UPDATE audit_events SET outcome = 'success'", "UPDATE"),
        ("DELETE FROM audit_events", "DELETE"),
        ("TRUNCATE audit_events", "TRUNCATE"),
    ] {
        let err = match store.execute_raw(sql).await {
            Ok(()) => panic!("audit_events allowed {operation} to a non-owner"),
            Err(err) => err.to_string(),
        };
        assert!(
            err.contains("append-only"),
            "the trigger must refuse {operation}: {err}"
        );
    }
    admin
        .execute_raw("REVOKE UPDATE, DELETE, TRUNCATE ON TABLE audit_events FROM vtop_runtime_test")
        .await
        .unwrap();

    // ---- 2a. The claim fence (#557): two runtime connections stand for two
    // engines on one shared ledger.
    let second = PgStateStore::connect(&runtime_conn).await.unwrap();
    test_battery::run_fencing_battery(&store, &second).await;

    // ---- 2b. Prune contract (#128) runs as the MAINTENANCE identity ----
    // The runtime role is denied DELETE by design (asserted above), so the
    // owner connection exercises pruning — mirroring production, where
    // `vtopctl prune-ledger` runs with a maintenance identity.
    let maintenance = PgStateStore::connect(&migrator_conn).await.unwrap();
    test_battery::run_prune_battery(&maintenance).await;
    store
        .prune_committed_history("2100-01-01T00:00:00+00:00", 10)
        .await
        .expect_err("the runtime identity must be denied ledger pruning");

    // ---- 2c. #664: the verification class survives a restart ----
    // A second runtime connection, with no claims of its own, stands for the
    // engine after a restart. Last of the batteries: it claims every
    // claimable row.
    test_battery::verification_class_before_restart(&store).await;
    let restarted = PgStateStore::connect(&runtime_conn).await.unwrap();
    test_battery::verification_class_after_restart(&restarted).await;

    // ---- 2c'. #736: a read of every row is one instant of the ledger, while
    // another identity prunes, moves and inserts rows.
    test_battery::seed_an_instant(&store).await;
    let mut change = || {
        let url = migrator_conn.clone();
        std::thread::spawn(move || {
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                let other = PgStateStore::connect(&url).await.unwrap();
                other
                    .execute_raw("DELETE FROM batches WHERE batch_id = 'instant-0'")
                    .await
                    .unwrap();
                other
                    .execute_raw("UPDATE batches SET state = 'failed' WHERE batch_id = 'instant-1'")
                    .await
                    .unwrap();
                other
                    .save_batch_state(&test_battery::sample_record("instant-new"))
                    .await
                    .unwrap();
            });
        })
        .join()
        .unwrap();
    };
    test_battery::a_read_of_every_row_is_one_instant(&store, &mut change).await;

    // ---- 2d. Review of #664: `vtopctl migrate` adding a column while an
    // engine runs. The runtime store's statements are prepared and cached
    // per connection; the migration identity adds a column; the same store
    // must keep reading whole rows. The column is dropped again after.
    test_battery::seed_rows_for_every_read_path(&store).await;
    test_battery::every_read_path_returns_whole_rows(&store).await;
    maintenance
        .execute_raw("ALTER TABLE batches ADD COLUMN vtop_test_later TEXT")
        .await
        .unwrap();
    test_battery::every_read_path_returns_whole_rows(&store).await;
    maintenance
        .execute_raw("ALTER TABLE batches DROP COLUMN vtop_test_later")
        .await
        .unwrap();

    // ---- 2e. An open batch of a source type that a newer release added.
    test_battery::seed_a_held_row(&store).await;
    let later = test_battery::A_LATER_SOURCE_TYPE;
    store.execute_raw(later).await.unwrap();
    test_battery::a_held_row_of_a_later_source_type_is_counted(&store).await;

    // ---- 3. Defense in depth: the DB trigger rejects a bypass ----
    // Write straight to the table (skipping update_batch_state's guard) to force
    // the illegal commit-before-verify the trigger exists to catch.
    store
        .execute_raw(
            "INSERT INTO batches \
             (batch_id, tenant, source_type, source_name, format, state, \
              progress_start_json, progress_end_json, created_at, updated_at) \
             VALUES ('trig-1','default','kafka','app','cef','batching','{}','{}','t','t')",
        )
        .await
        .unwrap();

    let err = store
        .execute_raw("UPDATE batches SET state = 'source_committed' WHERE batch_id = 'trig-1'")
        .await
        .expect_err("the trigger must reject commit-before-verified at the DB layer");
    assert!(
        err.to_string().contains("commit before verified"),
        "expected the trigger's message, got: {err}"
    );

    // Going through verified first is allowed.
    store
        .execute_raw("UPDATE batches SET state = 'verified' WHERE batch_id = 'trig-1'")
        .await
        .unwrap();
    store
        .execute_raw("UPDATE batches SET state = 'source_committed' WHERE batch_id = 'trig-1'")
        .await
        .expect("commit from verified must be allowed");

    // ---- 4. The trigger fires on INSERT too, not just UPDATE ----
    // A batch cannot be born committed; a direct INSERT of a source_committed row
    // would otherwise slip past an UPDATE-only trigger.
    let err = store
        .execute_raw(
            "INSERT INTO batches \
             (batch_id, tenant, source_type, source_name, format, state, \
              progress_start_json, progress_end_json, created_at, updated_at) \
             VALUES ('born-committed','default','kafka','app','cef','source_committed','{}','{}','t','t')",
        )
        .await
        .expect_err("inserting a source_committed row must be rejected");
    assert!(
        err.to_string().contains("commit before verified"),
        "expected the trigger to reject a born-committed insert, got: {err}"
    );

    // ---- 5. Nor born in any other state but batching (#625) ----
    // Born verified, a row could then be committed without ever having been
    // verified: the UPDATE to source_committed passes the trigger above.
    let err = store
        .execute_raw(
            "INSERT INTO batches \
             (batch_id, tenant, source_type, source_name, format, state, \
              progress_start_json, progress_end_json, created_at, updated_at) \
             VALUES ('born-verified','default','kafka','app','cef','verified','{}','{}','t','t')",
        )
        .await
        .expect_err("inserting a verified row must be rejected");
    assert!(
        err.to_string().contains("must be inserted as batching"),
        "expected the trigger to reject a born-verified insert, got: {err}"
    );

    // ---- 6. A page of a long path is a seek ----
    // `delete_after_commit` reads the history of a file by it. From the middle:
    // neither the rows above are read, nor those below the page. `ANALYZE`, as
    // autovacuum does it.
    admin
        .execute_raw(
            "INSERT INTO batches \
             (batch_id, tenant, source_type, source_name, format, state, \
              progress_start_json, progress_end_json, created_at, updated_at) \
             SELECT 'long-' || i, 'default', 'file', '/long.log', 'raw', 'batching', \
                    marker, marker, to_char(i, 'FM000000'), '' \
               FROM generate_series(1, 20000) AS i, \
                    (SELECT '{\"source_type\": \"file\", \"path\": \"/long.log\", \
                              \"inode\": 7, \"start_byte\": 0, \"end_byte\": 10, \
                              \"file_size\": 10, \"mtime\": \"\"}' AS marker) AS m; \
             UPDATE batches SET state = 'verified' WHERE source_name = '/long.log'; \
             UPDATE batches SET state = 'source_committed' WHERE source_name = '/long.log'; \
             ANALYZE batches;",
        )
        .await
        .unwrap();
    let below = ("010001", "");
    let of = vtop_core::types::SourceType::File;
    let rows = store.committed_batches_of_path(of, "/long.log", Some(below), 500);
    let ids: Vec<String> = rows
        .await
        .unwrap()
        .into_iter()
        .map(|row| row.batch_id)
        .collect();
    assert_eq!((ids.len(), &*ids[0]), (500, "long-10000"));
    let plan = admin.work_of_a_page_of_a_path("/long.log", below, 500);
    let plan = plan.await.unwrap();
    let scans: Vec<&String> = plan.iter().filter(|l| l.contains(" on batches")).collect();
    assert_eq!(scans.len(), 1, "{plan:#?}");
    assert!(scans[0].contains("idx_batches_commit_newest"), "{plan:#?}");
    let has = |what: &str| plan.iter().any(|line| line.contains(what));
    assert!(!has("Sort"), "{plan:#?}");
    assert!(!has("Rows Removed"), "{plan:#?}");

    // ---- 7. What a start asks about a file with a long history ----
    // The answer comes from the rows next to the byte, by the index that has
    // the ends of a path in their order.
    let long = test_battery::a_long_history_postgres("history", 20_000);
    admin.execute_raw(&long).await.unwrap();
    admin.execute_raw("ANALYZE batches").await.unwrap();
    test_battery::a_long_history_is_not_read_to_its_end(&store).await;
    for (inode, at, _) in test_battery::OF_A_LONG_HISTORY {
        let of = (test_battery::LONG_PATH, inode, at);
        let plan = admin.work_of_is_committed_from(of.0, of.1, of.2);
        let plan = plan.await.unwrap();
        let scans: Vec<&String> = plan.iter().filter(|l| l.contains(" on batches")).collect();
        let by_index = |line: &&String| line.contains("idx_batches_commit_cursor");
        assert!(
            !scans.is_empty() && scans.iter().all(by_index),
            "{of:?}: {plan:#?}"
        );
        let read = scans.iter().filter_map(|line| {
            let (_, rows) = line.split_once("actual rows=")?;
            let rows = rows.split(' ').next()?;
            Some(rows.parse::<f64>().expect("a number of rows"))
        });
        let most = 2.0 * vtop_state::store::NEAREST_ROWS as f64;
        assert!(read.sum::<f64>() <= most, "{of:?}: {plan:#?}");
    }

    // ---- 8. What is committed over a range ----
    // Many histories: the answer is that of the query that read every row of
    // the path.
    test_battery::write_the_histories(&store).await;
    let commit = test_battery::COMMIT_THE_HISTORIES;
    admin.execute_raw(commit).await.unwrap();
    let mut seen = test_battery::AnswersSeen::default();
    let mut parts = test_battery::PartsSeen::default();
    for ask in test_battery::questions_of_the_histories() {
        let whole = store.committed_over_from_the_whole_path(
            &ask.source_type,
            &ask.path,
            ask.inode,
            ask.range.clone(),
        );
        let whole = whole.await.unwrap();
        let answer = store.committed_over_within(
            ask.source_type.clone(),
            &ask.path,
            ask.inode,
            ask.range.clone(),
            (&ask.after.0, &ask.after.1),
            test_battery::LOW_LIMITS,
        );
        parts.compare(&ask, &answer.await.unwrap(), &whole);
        parts.compare_newest(&store, &ask, &whole).await;
        let below = store.committed_over_from_the_whole_path(
            &ask.source_type,
            &ask.path,
            ask.inode,
            0..ask.range.start + 1,
        );
        let (_, below) = below.await.unwrap();
        seen.compare(&store, &ask, whole, !below.is_empty()).await;
    }
    seen.check(false);
    parts.check();

    // A path with more rows than are read: each part gives the rows that only it
    // has.
    test_battery::write_the_rows_of_each_part(&store).await;
    for ask in test_battery::OF_EACH_PART {
        let (path, limits) = (test_battery::PARTS_PATH, test_battery::ONE_OF_EACH_PART);
        let (inode, range) = (ask.0, ask.1.clone());
        let of = vtop_core::types::SourceType::File;
        let answer = store.committed_over_within(of, path, inode, range, ("", ""), limits);
        test_battery::has_the_row_of_each_part(&ask, &answer.await.unwrap());
    }

    // A long history: no more rows are read than the limit of each question, and
    // no more of 100,000 than of 20,000. Nor does it take statistics of the path:
    // the longer one is asked about before it has any, and again with them.
    test_battery::what_is_committed_over_a_range_of_a_long_history(&store).await;
    let longer = "ALTER TABLE batches SET (autovacuum_enabled = false); ".to_owned()
        + &test_battery::a_long_history_postgres("longer", 100_000);
    admin.execute_raw(&longer).await.unwrap();
    let mut of_the_first = Vec::new();
    for (path, rows, late, first) in [
        ("/history.log", 20_000, "2020-01-01T05:31:40", "SELECT 1"),
        ("/longer.log", 100_000, "2020-01-02T03:45:00", "SELECT 1"),
        (
            "/longer.log",
            100_000,
            "2020-01-02T03:45:00",
            "ANALYZE batches",
        ),
    ] {
        admin.execute_raw(first).await.unwrap();
        let mut of_path = Vec::new();
        // Late in the file, amid it, the file that came after it, and one that has
        // no row there. After the last hundred rows, and after nearly none.
        for (inode, from) in [(1, rows * 10 - 1_000), (1, 100_000), (2, 100_000), (3, 0)] {
            for after in [late, "2020-01-01T00:00:10"] {
                let work = admin.work_of_committed_over(path, inode, from..from + 10, after);
                of_path.extend(work.await.unwrap().iter().map(rows_read));
            }
        }
        // A page of its rows, and whether a file is archived up to a byte.
        let page = admin.work_of_a_page_of_a_path(path, (late, ""), 500);
        of_path.push(rows_read(&(500, page.await.unwrap())));
        for (inode, at) in [(1, 100_000), (3, 100_000)] {
            let work = admin.work_of_is_committed_from(path, inode, at);
            let most = 2 * vtop_state::store::NEAREST_ROWS;
            of_path.push(rows_read(&(most, work.await.unwrap())));
        }
        if of_the_first.is_empty() {
            of_the_first.clone_from(&of_path);
        }
        assert_eq!(of_path, of_the_first, "{path}, {first}");
    }
    // All 20,000 of this one end at the same byte.
    for inode in [7, 3] {
        let work = admin.work_of_committed_over("/long.log", inode, 0..10, "");
        work.await.unwrap().iter().for_each(|work| {
            rows_read(work);
        });
    }
    let again = "ALTER TABLE batches RESET (autovacuum_enabled)";
    admin.execute_raw(again).await.unwrap();

    // ---- 9. The settings of that read end with it ----
    // One connection, so the next query has the one that the read had.
    let store = PgStateStore::connect_once(&runtime_conn).await.unwrap();
    let before = store.settings_of_a_connection().await.unwrap();
    assert_eq!(before.1, "on off read committed");
    let ask = || {
        let of = vtop_core::types::SourceType::File;
        store.committed_over(of, "/history.log", 1, 100_000..100_010, ("", ""))
    };
    ask().await.unwrap();
    let after = store.settings_of_a_connection().await.unwrap();
    assert_eq!(after, before, "after a read");
    // One that fails after it began.
    let rename = "ALTER TABLE batches RENAME COLUMN created_at TO created_at_away";
    admin.execute_raw(rename).await.unwrap();
    let failed = ask().await;
    let back = "ALTER TABLE batches RENAME COLUMN created_at_away TO created_at";
    admin.execute_raw(back).await.unwrap();
    failed.expect_err("a read of a table without the column");
    let after = store.settings_of_a_connection().await.unwrap();
    assert_eq!(after, before, "after a read that failed");
    // One that is dropped while it waits for the table, as at the deadline of a
    // request.
    let until = |lock: &str| {
        format!(
            "DO $$ BEGIN WHILE NOT EXISTS (SELECT 1 FROM pg_locks \
               WHERE relation = 'batches'::regclass AND {lock}) \
             LOOP PERFORM pg_sleep(0.01); END LOOP; END $$"
        )
    };
    let holder = PgStateStore::connect(&migrator_conn).await.unwrap();
    let hold = tokio::spawn(async move {
        let hold = "BEGIN; LOCK TABLE batches IN ACCESS EXCLUSIVE MODE; \
                    SELECT pg_sleep(3); COMMIT";
        holder.execute_raw(hold).await
    });
    let is_held = until("granted AND mode = 'AccessExclusiveLock'");
    admin.execute_raw(&is_held).await.unwrap();
    let is_waiting = until("NOT granted AND mode = 'AccessShareLock'");
    tokio::select! {
        answer = ask() => panic!("the table is locked: {answer:?}"),
        waiting = admin.execute_raw(&is_waiting) => waiting.unwrap(),
    }
    hold.await.unwrap().unwrap();
    let after = store.settings_of_a_connection().await.unwrap();
    assert_eq!(after, before, "after a read that was dropped");

    // ---- 10. What a prune reads ----
    // For each row it seeks the next one of the path, which it finds at once.
    let work = admin.work_of_a_prune("2021-01-01T00:00:00+00:00", 1_000);
    let [plan, _] = work.await.unwrap();
    let mut next_rows = 0;
    for (n, line) in plan.iter().enumerate() {
        if !line.contains(" on batches n") || line.contains("never executed") {
            continue;
        }
        next_rows += 1;
        assert!(line.contains("idx_batches_commit_newest"), "{plan:#?}");
        let next = plan[n + 1..].iter().take_while(|l| !l.contains("->"));
        let mut left_out = next.filter_map(|l| l.split_once("Rows Removed by Filter: "));
        assert_eq!(left_out.next(), None, "{plan:#?}");
    }
    assert_eq!(next_rows, 1, "{plan:#?}");

    // No more for each row on a long path, topic id or partition without one, before
    // PostgreSQL has statistics of it, with those of before, and with fresh ones.
    let ids = [Some("inc-1"), None];
    let partition = |id: Option<&str>, rows| {
        let topic = format!("long-partition-{}", id.unwrap_or("none"));
        test_battery::a_long_partition_postgres(&topic, id, rows)
    };
    let long = [
        test_battery::a_long_history_postgres("prune", 50_000),
        partition(ids[0], 50_000),
        partition(ids[1], 50_000),
    ];
    for one in &long {
        for has_others in [false, true] {
            let mut fill = "TRUNCATE batches; ANALYZE batches; \
                            ALTER TABLE batches SET (autovacuum_enabled = false); "
                .to_owned();
            if has_others {
                fill += &test_battery::a_long_history_postgres("other", 2_000);
                // Too new to go.
                fill += "UPDATE batches SET updated_at = '2200'; ANALYZE batches; ";
            }
            admin.execute_raw(&(fill + one)).await.unwrap();
            for statistics in ["SELECT 1", "ANALYZE batches"] {
                admin.execute_raw(statistics).await.unwrap();
                for plan in admin.work_of_a_prune("2100", 500).await.unwrap() {
                    let looks = one_row_for_each(&plan, 500);
                    assert!(looks > 0, "{has_others}, {statistics}: {plan:#?}");
                }
            }
        }
    }
    let again = "ALTER TABLE batches RESET (autovacuum_enabled)";
    admin.execute_raw(again).await.unwrap();

    // ---- 11. The rows a prune deletes ----
    // Over many histories, in passes of a few rows: each pass finds the rows that
    // the predicate of before finds, and deletes some of them.
    admin.execute_raw("DELETE FROM batches").await.unwrap();
    test_battery::write_the_histories(&admin).await;
    test_battery::write_the_kafka_histories(&admin).await;
    admin.execute_raw(commit).await.unwrap();
    let kept = "SELECT batch_id FROM batches ORDER BY batch_id COLLATE \"C\"";
    let before = include_str!("data/prune_predicate_before.sql");
    let before = before
        .replace("$1", "'source_committed'")
        .replace("$2", "'2100'")
        .replace("$4", "'superseded'");
    let before = format!(
        "SELECT b.batch_id FROM batches b WHERE \n{before} ORDER BY b.batch_id COLLATE \"C\""
    );
    let mut passes = 0;
    loop {
        let expected = admin.ids_of(&before).await.unwrap();
        if passes == 0 {
            let of_kafka = |id: &&String| id.replace("-kept-", "").contains("-k");
            let kafka = expected.iter().filter(of_kafka).count();
            assert!(kafka > 100 && expected.len() - kafka > 100, "{kafka}");
        }
        let listed = admin.prune_candidates("2100", 100_000).await.unwrap();
        let mut listed: Vec<String> = listed.into_iter().map(|row| row.batch_id).collect();
        listed.sort();
        assert_eq!(listed, expected, "pass {passes}");
        let rows = admin.ids_of(kept).await.unwrap();
        // The two statements that delete, in turn.
        let deleted = if passes % 2 == 0 {
            admin.prune_committed_history("2100", 40).await.unwrap()
        } else {
            let ids: Vec<String> = rows.iter().step_by(9).cloned().collect();
            admin.prune_listed("2100", &ids).await.unwrap()
        };
        let left = admin.ids_of(kept).await.unwrap();
        let gone: Vec<&String> = rows.iter().filter(|id| !left.contains(id)).collect();
        assert_eq!(gone.len() as u64, deleted, "pass {passes}");
        assert!(
            gone.iter().all(|id| expected.contains(id)),
            "pass {passes}: {gone:?}"
        );
        passes += 1;
        if expected.is_empty() {
            break;
        }
        assert!(passes < 500, "{} rows are left to delete", expected.len());
    }

    // ---- 12. A prune that is given up at its deadline ----
    // It waits for a row that another client has. Nothing is deleted, also when
    // the server goes on with it, and the next one deletes the rows.
    admin.execute_raw("DELETE FROM batches").await.unwrap();
    admin
        .execute_raw(&test_battery::a_long_history_postgres("given-up", 50))
        .await
        .unwrap();
    let listed = admin.prune_candidates("2100", 100).await.unwrap();
    let ids: Vec<String> = listed.into_iter().map(|row| row.batch_id).collect();
    assert!(ids.len() > 10, "{ids:?}");
    let holder = PgStateStore::connect(&migrator_conn).await.unwrap();
    let last = ids[ids.len() - 1].clone();
    let hold = tokio::spawn(async move {
        let hold = format!(
            "BEGIN; UPDATE batches SET tenant = tenant WHERE batch_id = '{last}'; \
             SELECT pg_sleep(3); COMMIT"
        );
        holder.execute_raw(&hold).await
    });
    let of_batches = "wait_event_type = 'Lock' AND query LIKE 'DELETE FROM batches%'";
    let is_waiting = format!(
        "DO $$ BEGIN WHILE NOT EXISTS (SELECT 1 FROM pg_stat_activity WHERE {of_batches}) \
         LOOP PERFORM pg_sleep(0.01); PERFORM pg_stat_clear_snapshot(); END LOOP; END $$"
    );
    let is_held = "DO $$ BEGIN WHILE NOT EXISTS (SELECT 1 FROM pg_stat_activity \
         WHERE wait_event = 'PgSleep' AND query LIKE '%SET tenant = tenant%' \
           AND pid <> pg_backend_pid()) \
         LOOP PERFORM pg_sleep(0.01); PERFORM pg_stat_clear_snapshot(); END LOOP; END $$";
    admin.execute_raw(is_held).await.unwrap();
    let other = PgStateStore::connect(&migrator_conn).await.unwrap();
    tokio::select! {
        answer = other.prune_listed("2100", &ids) => panic!("a row is locked: {answer:?}"),
        waiting = admin.execute_raw(&is_waiting) => waiting.unwrap(),
    }
    hold.await.unwrap().unwrap();
    let is_over = "DO $$ BEGIN WHILE EXISTS (SELECT 1 FROM pg_stat_activity \
         WHERE state <> 'idle' AND query LIKE 'DELETE FROM batches%') \
         LOOP PERFORM pg_sleep(0.01); PERFORM pg_stat_clear_snapshot(); END LOOP; END $$";
    admin.execute_raw(is_over).await.unwrap();
    let left = admin.prune_candidates("2100", 100).await.unwrap();
    assert_eq!(
        left.len(),
        ids.len(),
        "a prune that was given up deleted rows"
    );
    let deleted = admin.prune_listed("2100", &ids).await.unwrap();
    assert_eq!(deleted, ids.len() as u64, "the next one");
}

/// The scans that `plan` ran once for each of `rows` rows. None read more than one
/// row a time, nor the entries of an index for more than that.
fn one_row_for_each(plan: &[String], rows: u32) -> usize {
    let mut scans = 0;
    for (n, line) in plan.iter().enumerate() {
        let Some((_, of)) = line.split_once("(actual rows=") else {
            continue;
        };
        if !line.contains(" Scan") || !of.contains(&format!("loops={rows})")) {
            continue;
        }
        scans += 1;
        let read = of.split(' ').next().unwrap_or_default();
        let read: f64 = read.parse().expect("a number of rows");
        assert!(read <= 1.0, "{line}: {plan:#?}");
        let mut below = plan[n + 1..].iter().take_while(|l| !l.contains("->"));
        assert!(
            !below.any(|l| l.contains("Rows Removed")),
            "{line}: {plan:#?}"
        );
    }
    scans
}

/// The rows that the scans of a plan passed on, and those they read and left out:
/// no more than the most of them.
fn rows_read((most, plan): &(i64, Vec<String>)) -> f64 {
    let (mut read, mut of_scan, mut scans) = (0.0, false, 0);
    for line in plan {
        let passed = line.split_once("actual rows=");
        if passed.is_some() || line.contains("(never executed)") {
            of_scan = line.contains(" on batches");
            scans += usize::from(of_scan);
        }
        let left_out = line.split_once("Rows Removed by ");
        let left_out = left_out.and_then(|(_, by)| by.split_once(": "));
        if let (true, Some((_, rows))) = (of_scan, passed.or(left_out)) {
            let rows = rows.split(' ').next().unwrap_or_default();
            read += rows.parse::<f64>().expect("a number of rows");
        }
    }
    assert!(scans > 0, "{plan:#?}");
    assert!(read <= *most as f64, "{read} rows, not {most}: {plan:#?}");
    read
}
