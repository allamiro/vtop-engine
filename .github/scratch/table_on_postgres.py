"""Scratch only: every rig of the every-source table gets a PostgreSQL database
of its own, made fresh, instead of a SQLite file."""
p = "crates/vtop-cli/src/engine/tests/source_matrix.rs"
s = open(p).read()
def r(a, b):
    global s
    assert s.count(a) == 1, (s.count(a), a)
    s = s.replace(a, b)
r("        // The objects are read back as text.\n", """        cfg.engine.state_store = postgres_ledger(dir.path()).await;
        // The objects are read back as text.
""")
# Making a database takes over a second on a busy runner, and sqlx says so.
r("        for line in &lines[from..] {\n", """        for line in &lines[from..] {
            // Nor is it about a source that a connection came late.
            if line.contains("sqlx::pool::acquire: acquired connection") {
                println!("slow connection: {line}");
                continue;
            }
            if line.contains("sqlx::query: slow statement") {
                continue;
            }
""")
s += '''
async fn postgres_ledger(dir: &Path) -> vtop_core::config::StateStoreConfig {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicUsize, Ordering};
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    // One at a time: CREATE DATABASE copies template1, which must be idle.
    static CREATE: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    let name = format!("vtop_matrix_{}", NEXT.fetch_add(1, Ordering::SeqCst));
    let admin = std::env::var("VTOP_TEST_POSTGRES").expect("VTOP_TEST_POSTGRES");
    let url = format!("{}/{name}", admin.rsplit_once('/').unwrap().0);
    let _one = CREATE.lock().await;
    vtop_state::migrate_state_store(&admin).await.unwrap();
    let on = vtop_state::PgStateStore::connect(&admin).await.unwrap();
    for sql in [
        format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"),
        format!("CREATE DATABASE {name}"),
    ] {
        on.execute_raw(Box::leak(sql.into_boxed_str())).await.unwrap();
    }
    vtop_state::migrate_state_store(&url).await.unwrap();
    println!("matrix ledger: PostgreSQL database {name}");
    let file = dir.join("state-store-url");
    std::fs::write(&file, &url).unwrap();
    std::fs::set_permissions(&file, std::fs::Permissions::from_mode(0o600)).unwrap();
    vtop_core::config::StateStoreConfig::File(vtop_core::config::StateStoreFileRef {
        file: file.display().to_string(),
    })
}
'''
open(p, "w").write(s)
