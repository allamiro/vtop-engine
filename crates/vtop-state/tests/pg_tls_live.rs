//! What a real PostgreSQL server negotiates with the state store's TLS.
//!
//! The ground truth for `tests/pg_tls_group.rs`, whose servers are rustls:
//! a `GroupSniffer` in front of a real PostgreSQL with TLS on reads the
//! ClientHello and the server's choice off the wire while vtop-state
//! migrates the schema and opens the store through it with
//! `sslmode=verify-full`.
//!
//! A second test changes `ssl_groups` on a PostgreSQL 18 server while a store
//! is open, to show which connections the change reaches.
//!
//! Both run only when `VTOP_TEST_POSTGRES_TLS_UPSTREAM` is set; without it
//! they skip, so a plain `cargo test` needs no database. The `postgres
//! backend (battery)` legs of `.github/workflows/postgres-matrix.yml` turn
//! TLS on in their service and set:
//!
//! - `VTOP_TEST_POSTGRES_TLS_UPSTREAM`: the server's `host:port`, an IP
//!   address;
//! - `VTOP_TEST_POSTGRES_TLS_CA`: the PEM file of the CA that signed the
//!   server's certificate, issued for `db.vtop.test`;
//! - `VTOP_TEST_POSTGRES_TLS_EXPECT`: the group the server should choose, as
//!   its `vtop_tls_*` metric label (`x25519mlkem768`, `x25519`,
//!   `secp256r1`, ...). The `ssl_groups` test does not read it.
//!
//! The role and database are the service's own, `vtop`/`vtop`. The
//! `ssl_groups` test needs that role to be a superuser, and leaves the server
//! on the default groups.
//!
//! Build with `--features postgres`.

use std::net::SocketAddr;
use std::time::Duration;

use rustls::{NamedGroup, ProtocolVersion};
use sqlx::{AssertSqlSafe, Connection, PgConnection};
use vtop_state::pg_store::PgStateStore;
use vtop_state::StateStore;
use vtop_tls::testkit::{GroupSniffer, Preamble, ServerOutcome, Sniffed};
use vtop_tls::GroupName;

/// The name in the server certificate the workflow mints.
const HOST: &str = "db.vtop.test";
const WAIT: Duration = Duration::from_secs(30);
/// How long to wait for one more connection after the work is done. The
/// pools have opened every connection they will by then.
const QUIET: Duration = Duration::from_secs(2);

/// The groups a client that has not met the server sends key shares for.
const FIRST_SHARES: [NamedGroup; 2] = [NamedGroup::X25519MLKEM768, NamedGroup::secp384r1];

struct Live {
    upstream: SocketAddr,
    ca: String,
}

fn live() -> Option<Live> {
    let upstream = std::env::var("VTOP_TEST_POSTGRES_TLS_UPSTREAM").ok()?;
    let upstream: SocketAddr = upstream.parse().unwrap_or_else(|e| {
        panic!("VTOP_TEST_POSTGRES_TLS_UPSTREAM={upstream:?} is not an IP address and port: {e}")
    });
    let ca = std::env::var("VTOP_TEST_POSTGRES_TLS_CA")
        .expect("VTOP_TEST_POSTGRES_TLS_CA must name the CA file when the upstream is set");
    Some(Live { upstream, ca })
}

fn pg_url(host: &str, port: u16, ca: &str) -> String {
    format!(
        "postgres://vtop:vtop@{host}:{port}/vtop?sslmode=verify-full&sslrootcert={ca}&hostaddr=127.0.0.1"
    )
}

/// Every connection the sniffer saw, until none arrives for [`QUIET`].
async fn drain(sniffer: &GroupSniffer) -> Vec<Sniffed> {
    let mut seen = Vec::new();
    while let Some(sniffed) = sniffer.next(QUIET).await {
        seen.push(sniffed);
    }
    seen
}

/// What one connection offered and got, checked for what holds on every
/// connection: the hybrid group first in the offer, TLS 1.3, and a
/// HelloRetryRequest exactly when the client sent no share for the group the
/// server chose. Returns the key shares and that group.
fn checked(what: &str, sniffed: &Sniffed) -> (Vec<NamedGroup>, NamedGroup) {
    let hello = sniffed
        .client_hello
        .as_ref()
        .unwrap_or_else(|e| panic!("{what}: no ClientHello read: {e}"));
    let ServerOutcome::Chose { version, group, .. } = &sniffed.server else {
        panic!("{what}: the server did not choose: {:?}", sniffed.server);
    };
    eprintln!(
        "{what}: client offered {:?} with shares {:?}; server sent {}{version:?} on {group:?}",
        hello.supported_groups,
        hello.key_shares,
        match sniffed.hello_retry_request {
            Some(asked) => format!("a HelloRetryRequest for {asked:?}, then "),
            None => String::new(),
        },
    );
    assert_eq!(
        hello.supported_groups.first(),
        Some(&NamedGroup::X25519MLKEM768),
        "{what}: the client's first group; it offered {:?}",
        hello.supported_groups
    );
    assert_eq!(*version, ProtocolVersion::TLSv1_3, "{what}: TLS version");
    let group = group.unwrap_or_else(|| panic!("{what}: a TLS 1.3 handshake names its group"));
    let retry = (!hello.key_shares.contains(&group)).then_some(group);
    assert_eq!(
        sniffed.hello_retry_request, retry,
        "{what}: a HelloRetryRequest exactly when the client sent no share for {group:?}; it \
         sent {:?}",
        hello.key_shares
    );
    (hello.key_shares.clone(), group)
}

#[tokio::test]
async fn a_real_server_negotiates_the_expected_group_with_the_hybrid_group_offered_first() {
    let Some(live) = live() else {
        eprintln!("skipping: VTOP_TEST_POSTGRES_TLS_UPSTREAM is not set");
        return;
    };
    let expect = std::env::var("VTOP_TEST_POSTGRES_TLS_EXPECT")
        .expect("VTOP_TEST_POSTGRES_TLS_EXPECT must name the group the server should choose");
    let sniffer = GroupSniffer::start(live.upstream, Preamble::Postgres)
        .await
        .expect("start the sniffer");
    let port = sniffer.local_addr().port();
    let url = pg_url(HOST, port, &live.ca);

    // DDL over TLS, then the engine's own open (connect and schema check)
    // and a read.
    tokio::time::timeout(WAIT, PgStateStore::migrate(&url))
        .await
        .expect("migrate within its bound")
        .expect("migrate over verified TLS");
    let store = vtop_state::connect_state_store_with_deadline(&url, WAIT)
        .await
        .expect("open the store over verified TLS");
    store
        .list_batches()
        .await
        .expect("read the ledger over verified TLS");
    drop(store);

    let seen = drain(&sniffer).await;
    assert!(
        seen.len() >= 2,
        "expected a connection for the migration and one for the store, saw {}: {seen:?}",
        seen.len()
    );
    for (i, sniffed) in seen.iter().enumerate() {
        let (shares, group) = checked(&format!("connection {i}"), sniffed);
        assert_eq!(
            GroupName::from(group).as_label(),
            expect,
            "connection {i}: the group the server chose"
        );
        if i == 0 {
            // With these shares, `checked` has seen a HelloRetryRequest
            // unless the server chose the hybrid group.
            assert_eq!(shares, FIRST_SHARES, "key shares of a first connection");
        }
    }

    // The same server under another name: verify-full must refuse it.
    let wrong = pg_url("wrong.vtop.test", port, &live.ca);
    let refused = vtop_state::connect_state_store_with_deadline(&wrong, WAIT).await;
    let message = match refused {
        Ok(_) => panic!("a certificate for {HOST} was accepted for wrong.vtop.test"),
        Err(e) => e.to_string(),
    };
    assert!(
        message.contains("certificate"),
        "the refusal must be about the certificate: {message}"
    );
}

/// The pool under test names its sessions, so the test can end them.
const APPLICATION: &str = "vtop_ssl_groups_test";

/// A session on the server itself, not through the sniffer.
async fn admin(live: &Live) -> PgConnection {
    let url = format!(
        "postgres://vtop:vtop@{}/vtop?sslmode=disable",
        live.upstream
    );
    PgConnection::connect(&url)
        .await
        .expect("open an admin session")
}

/// Set `ssl_groups` and reload, as an operator would, and wait until a new
/// session shows the value. The postmaster re-reads its settings and rebuilds
/// its TLS context before it forks again, so a new session that shows the
/// value was forked from a postmaster that already uses it.
async fn set_ssl_groups(live: &Live, groups: &str) {
    let mut session = admin(live).await;
    sqlx::raw_sql(AssertSqlSafe(format!(
        "ALTER SYSTEM SET ssl_groups = '{groups}'"
    )))
    .execute(&mut session)
    .await
    .expect("set ssl_groups");
    sqlx::raw_sql("SELECT pg_reload_conf()")
        .execute(&mut session)
        .await
        .expect("reload");
    tokio::time::timeout(WAIT, async {
        loop {
            let now: String = sqlx::query_scalar("SHOW ssl_groups")
                .fetch_one(&mut admin(live).await)
                .await
                .expect("read ssl_groups");
            if now == groups {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("ssl_groups did not become {groups:?} after a reload"));
}

/// End the sessions of the pool under test and wait until they are gone, so
/// the pool's next use opens a new connection.
async fn end_sessions(live: &Live) {
    let mut session = admin(live).await;
    tokio::time::timeout(WAIT, async {
        loop {
            let left: i64 = sqlx::query_scalar(
                "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity \
                 WHERE application_name = $1",
            )
            .bind(APPLICATION)
            .fetch_one(&mut session)
            .await
            .expect("end the pool's sessions");
            if left == 0 {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the pool's sessions end");
}

/// Use the store and return the first connection the pool opened since the
/// last look. (A pool may open a second at once, which already remembers the
/// group the first one got.)
async fn use_store(what: &str, store: &dyn StateStore, sniffer: &GroupSniffer) -> Sniffed {
    store.list_batches().await.expect("read the ledger");
    let seen = drain(sniffer).await;
    assert!(
        !seen.is_empty(),
        "{what}: no new connection reached the server"
    );
    seen.into_iter().next().expect("not empty")
}

/// `ssl_groups` changed under an open store, as docs/POSTGRES_DEPLOYMENT.md
/// describes it. rustls remembers the group a server chose and sends a share
/// for that one alone on the next connection, and sqlx keeps one rustls
/// config for the life of a pool. So a pool that met the server on X25519
/// stays on X25519 after the hybrid group is put first with `:`, on new
/// connections too, because OpenSSL prefers a share it already has within
/// one tuple. A new pool, which is what a restarted engine has, gets the
/// hybrid group. With `/` the hybrid group is a tuple of its own and the
/// server asks the old pool for it.
///
/// PostgreSQL 18 with OpenSSL 3.5 or newer only.
#[tokio::test]
async fn a_change_of_ssl_groups_reaches_a_new_pool_but_an_open_one_only_with_a_tuple() {
    use NamedGroup::{X25519, X25519MLKEM768};
    const DEFAULT: &str = "X25519:prime256v1";

    let Some(live) = live() else {
        eprintln!("skipping: VTOP_TEST_POSTGRES_TLS_UPSTREAM is not set");
        return;
    };
    let sniffer = GroupSniffer::start(live.upstream, Preamble::Postgres)
        .await
        .expect("start the sniffer");
    let url = format!(
        "{}&application_name={APPLICATION}",
        pg_url(HOST, sniffer.local_addr().port(), &live.ca)
    );
    PgStateStore::migrate(&url).await.expect("migrate");
    drain(&sniffer).await;

    for (groups, open_pool_gets) in [
        ("X25519MLKEM768:X25519:prime256v1", X25519),
        ("X25519MLKEM768/X25519:prime256v1", X25519MLKEM768),
    ] {
        set_ssl_groups(&live, DEFAULT).await;
        let open = vtop_state::connect_state_store_with_deadline(&url, WAIT)
            .await
            .expect("open a store on the default groups");
        let what = format!("{DEFAULT}, new pool");
        let (shares, group) = checked(&what, &use_store(&what, &*open, &sniffer).await);
        assert_eq!((&shares[..], group), (&FIRST_SHARES[..], X25519), "{what}");

        set_ssl_groups(&live, groups).await;
        end_sessions(&live).await;
        let what = format!("{groups}, pool open since before the change");
        let (shares, group) = checked(&what, &use_store(&what, &*open, &sniffer).await);
        assert_eq!(
            (&shares[..], group),
            (&[X25519][..], open_pool_gets),
            "{what}"
        );
        drop(open);

        let restarted = vtop_state::connect_state_store_with_deadline(&url, WAIT)
            .await
            .expect("open a new store after the change");
        let what = format!("{groups}, new pool");
        let (shares, group) = checked(&what, &use_store(&what, &*restarted, &sniffer).await);
        assert_eq!(
            (&shares[..], group),
            (&FIRST_SHARES[..], X25519MLKEM768),
            "{what}"
        );
        drop(restarted);
        end_sessions(&live).await;
    }
    set_ssl_groups(&live, DEFAULT).await;
}
