//! What a real PostgreSQL server negotiates with the state store's TLS.
//!
//! The ground truth for `tests/pg_tls_group.rs`, whose servers are rustls:
//! a `GroupSniffer` in front of a real PostgreSQL with TLS on reads the
//! ClientHello and the server's choice off the wire while vtop-state
//! migrates the schema and opens the store through it with
//! `sslmode=verify-full`.
//!
//! Runs only when `VTOP_TEST_POSTGRES_TLS_UPSTREAM` is set; without it the
//! test skips, so a plain `cargo test` needs no database. The `postgres
//! backend (battery)` legs of `.github/workflows/postgres-matrix.yml` turn
//! TLS on in their service and set:
//!
//! - `VTOP_TEST_POSTGRES_TLS_UPSTREAM`: the server's `host:port`, an IP
//!   address;
//! - `VTOP_TEST_POSTGRES_TLS_CA`: the PEM file of the CA that signed the
//!   server's certificate, issued for `db.vtop.test`;
//! - `VTOP_TEST_POSTGRES_TLS_EXPECT`: the group the server should choose, as
//!   its `vtop_tls_*` metric label (`x25519mlkem768`, `x25519`,
//!   `secp256r1`, ...).
//!
//! The role and database are the service's own, `vtop`/`vtop`.
//!
//! Build with `--features postgres`.

use std::net::SocketAddr;
use std::time::Duration;

use rustls::{NamedGroup, ProtocolVersion};
use vtop_state::pg_store::PgStateStore;
use vtop_tls::testkit::{GroupSniffer, Preamble, ServerOutcome, Sniffed};
use vtop_tls::GroupName;

/// The name in the server certificate the workflow mints.
const HOST: &str = "db.vtop.test";
const WAIT: Duration = Duration::from_secs(30);
/// How long to wait for one more connection after the work is done. The
/// pools have opened every connection they will by then.
const QUIET: Duration = Duration::from_secs(2);

struct Live {
    upstream: SocketAddr,
    ca: String,
    expect: String,
}

fn live() -> Option<Live> {
    let upstream = std::env::var("VTOP_TEST_POSTGRES_TLS_UPSTREAM").ok()?;
    let upstream: SocketAddr = upstream.parse().unwrap_or_else(|e| {
        panic!("VTOP_TEST_POSTGRES_TLS_UPSTREAM={upstream:?} is not an IP address and port: {e}")
    });
    let ca = std::env::var("VTOP_TEST_POSTGRES_TLS_CA")
        .expect("VTOP_TEST_POSTGRES_TLS_CA must name the CA file when the upstream is set");
    let expect = std::env::var("VTOP_TEST_POSTGRES_TLS_EXPECT")
        .expect("VTOP_TEST_POSTGRES_TLS_EXPECT must name the group the server should choose");
    Some(Live {
        upstream,
        ca,
        expect,
    })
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

#[tokio::test]
async fn a_real_server_negotiates_the_expected_group_with_the_hybrid_group_offered_first() {
    let Some(live) = live() else {
        eprintln!("skipping: VTOP_TEST_POSTGRES_TLS_UPSTREAM is not set");
        return;
    };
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
        let hello = sniffed
            .client_hello
            .as_ref()
            .unwrap_or_else(|e| panic!("connection {i}: no ClientHello read: {e}"));
        assert_eq!(
            hello.supported_groups.first(),
            Some(&NamedGroup::X25519MLKEM768),
            "connection {i}: the client's first group; it offered {:?}",
            hello.supported_groups
        );
        let ServerOutcome::Chose { version, group, .. } = &sniffed.server else {
            panic!(
                "connection {i}: the server did not choose: {:?}",
                sniffed.server
            );
        };
        let label = group.map(|g| GroupName::from(g).as_label());
        eprintln!(
            "connection {i}: client offered {:?} with shares {:?}; server sent {}{version:?} on {group:?}",
            hello.supported_groups,
            hello.key_shares,
            match sniffed.hello_retry_request {
                Some(asked) => format!("a HelloRetryRequest for {asked:?}, then "),
                None => String::new(),
            },
        );
        assert_eq!(
            *version,
            ProtocolVersion::TLSv1_3,
            "connection {i}: TLS version"
        );
        assert_eq!(
            label,
            Some(live.expect.as_str()),
            "connection {i}: the group the server chose (expected {})",
            live.expect
        );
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
