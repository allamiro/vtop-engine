//! What the PostgreSQL state store's TLS offers and negotiates.
//!
//! sqlx builds its own rustls client config and exposes no TLS state, so
//! VTOP cannot ask it what it offered or what a server chose. These tests
//! read both off the wire instead: vtop-state's own connect path dials a
//! `GroupSniffer` in front of a `RecordingServer` (vtop-tls's test kit),
//! which answers PostgreSQL's `SSLRequest` and then handshakes as a server
//! with the groups each test gives it. The recording server closes once the
//! handshake is over, so every connect here then fails at the PostgreSQL
//! protocol layer. The tests judge the handshake, not the connect.
//!
//! The URL names a host outside loopback (`db.vtop.test`) and reaches
//! 127.0.0.1 through `hostaddr`. So the engine's policy for remote hosts
//! (`sslmode=verify-full` or nothing) applies, and sqlx verifies the
//! certificate against that name: the cases with another name or another CA
//! fail, which shows the verification is in play.
//!
//! No database is involved. Build with `--features postgres`.

use std::time::Duration;

use rustls::crypto::aws_lc_rs::kx_group::{SECP256R1, X25519};
use rustls::{NamedGroup, ProtocolVersion};
use vtop_tls::testkit::{
    GroupSniffer, Negotiated, Preamble, Recorded, RecordingServer, ServerOptions, ServerOutcome,
    Sniffed, TestPki,
};

/// A name outside loopback, so the engine's policy for remote hosts applies.
const HOST: &str = "db.vtop.test";
const WAIT: Duration = Duration::from_secs(10);

/// What sqlx offers: rustls's aws-lc-rs default provider as it is, which on
/// rustls 0.23.49 is the hybrid group, P-384, X25519, P-256. The ring stack
/// this replaced offered P-384, X25519, P-256 and no hybrid group.
const OFFERED: [NamedGroup; 4] = [
    NamedGroup::X25519MLKEM768,
    NamedGroup::secp384r1,
    NamedGroup::X25519,
    NamedGroup::secp256r1,
];
/// rustls's default key-share selector (`PostQuantumAndClassical`) shares
/// the first post-quantum group and the first classical one. In sqlx's list
/// that classical one is P-384, so there is no X25519 share: a server that
/// wants X25519 or P-256 asks for it with a HelloRetryRequest. This holds for
/// a pool's first connection to a server. After it, rustls shares only the
/// group that server chose (`tests/pg_tls_live.rs` shows both).
const KEY_SHARES: [NamedGroup; 2] = [NamedGroup::X25519MLKEM768, NamedGroup::secp384r1];

/// One connect through the sniffer, as each of the three saw it.
struct Attempt {
    /// The connect's own result. Always an error (the server closes after
    /// the handshake); its text matters when the handshake itself failed.
    connect: Result<(), String>,
    recorded: Recorded,
    sniffed: Sniffed,
}

/// Start a recording server presenting `server_pki`'s leaf, put a sniffer
/// in front of it, and connect through vtop-state with `sslmode`,
/// `sslrootcert` holding `trusted`'s CA, and `host` as the name to verify.
async fn connect_through(
    options: ServerOptions,
    server_pki: &TestPki,
    trusted: &TestPki,
    host: &str,
    sslmode: &str,
) -> Attempt {
    let server = RecordingServer::start(server_pki, options.postgres())
        .await
        .expect("start the recording server");
    let sniffer = GroupSniffer::start(server.local_addr(), Preamble::Postgres)
        .await
        .expect("start the sniffer");
    let dir = tempfile::tempdir().expect("a temporary directory");
    let ca = dir.path().join("ca.pem");
    std::fs::write(&ca, trusted.ca_pem()).expect("write the CA");
    let url = format!(
        "postgres://vtop:vtop@{host}:{port}/vtop?sslmode={sslmode}&sslrootcert={ca}&hostaddr=127.0.0.1",
        port = sniffer.local_addr().port(),
        ca = ca.display(),
    );
    let connect = vtop_state::connect_state_store_with_deadline(&url, WAIT)
        .await
        .map(drop)
        .map_err(|e| e.to_string());
    let recorded = server
        .next(WAIT)
        .await
        .expect("the server recorded the connection");
    let sniffed = sniffer
        .next(WAIT)
        .await
        .expect("the sniffer reported the connection");
    Attempt {
        connect,
        recorded,
        sniffed,
    }
}

/// The ClientHello, as the sniffer read it and as rustls parsed it on the
/// server side, offers [`OFFERED`] with [`KEY_SHARES`].
fn assert_offered(attempt: &Attempt) {
    let hello = attempt
        .sniffed
        .client_hello
        .as_ref()
        .expect("the sniffer read the ClientHello");
    assert_eq!(
        hello.supported_groups, OFFERED,
        "supported_groups of sqlx's ClientHello, most preferred first"
    );
    assert_eq!(
        hello.key_shares, KEY_SHARES,
        "key shares in sqlx's first ClientHello"
    );
    assert_eq!(
        attempt.recorded.offered_groups, OFFERED,
        "rustls's own parse of the same ClientHello"
    );
}

/// The handshake completed on `group` under TLS 1.3, by the server's record
/// and by the bytes, with a HelloRetryRequest for `retry` or none.
fn assert_negotiated(attempt: &Attempt, group: NamedGroup, retry: Option<NamedGroup>) {
    assert_eq!(
        attempt.recorded.outcome,
        Ok(Negotiated {
            group: Some(group),
            version: ProtocolVersion::TLSv1_3,
            resumed: false,
        }),
        "the server's record of the handshake (the connect said: {:?})",
        attempt.connect
    );
    assert_eq!(
        attempt.sniffed.hello_retry_request, retry,
        "HelloRetryRequest on the wire"
    );
    match &attempt.sniffed.server {
        ServerOutcome::Chose {
            version, group: g, ..
        } => {
            assert_eq!(*version, ProtocolVersion::TLSv1_3, "version on the wire");
            assert_eq!(*g, Some(group), "the ServerHello's group on the wire");
        }
        other => panic!("the sniffer saw no ServerHello: {other:?}"),
    }
    assert_eq!(
        attempt.recorded.server_name.as_deref(),
        Some(HOST),
        "sqlx names the URL's host in SNI, not the hostaddr"
    );
}

/// The pin under the tests below: sqlx takes rustls's aws-lc-rs default
/// provider whole, so a rustls release that reorders it changes what the
/// state store offers. This fails first, naming the new order.
#[test]
fn rustls_aws_lc_rs_default_groups_are_what_sqlx_offers() {
    let groups: Vec<NamedGroup> = rustls::crypto::aws_lc_rs::default_provider()
        .kx_groups
        .iter()
        .map(|g| g.name())
        .collect();
    assert_eq!(
        groups, OFFERED,
        "rustls's aws-lc-rs default key-exchange groups changed; update OFFERED, \
         docs/SECURITY_MODEL.md section 2 and docs/POSTGRES_DEPLOYMENT.md"
    );
}

/// The ring stack offered no hybrid group at all, whatever the server had.
#[tokio::test]
async fn the_client_offers_the_hybrid_group_first_and_takes_it_from_a_server_that_has_it() {
    let pki = TestPki::new(&[HOST]);
    let attempt = connect_through(ServerOptions::hybrid(), &pki, &pki, HOST, "verify-full").await;
    assert_offered(&attempt);
    assert_negotiated(&attempt, NamedGroup::X25519MLKEM768, None);
}

/// PostgreSQL 18's default `ssl_groups` is `X25519:prime256v1`: no hybrid
/// group, and no P-384 to match the client's classical share, so the server
/// asks for an X25519 share and completes on it.
#[tokio::test]
async fn a_server_with_postgresql_18_default_groups_completes_on_x25519() {
    let pki = TestPki::new(&[HOST]);
    let attempt = connect_through(
        ServerOptions::with_groups(vec![X25519, SECP256R1]),
        &pki,
        &pki,
        HOST,
        "verify-full",
    )
    .await;
    assert_offered(&attempt);
    assert_negotiated(&attempt, NamedGroup::X25519, Some(NamedGroup::X25519));
}

/// PostgreSQL 15 to 17 hand OpenSSL one curve, `ssl_ecdh_curve`
/// (`prime256v1` by default), as the whole group list. The client sent no
/// P-256 share, so the server asks for one and the handshake completes on
/// P-256.
#[tokio::test]
async fn a_server_with_p256_only_asks_for_a_p256_share_and_completes_on_it() {
    let pki = TestPki::new(&[HOST]);
    let attempt = connect_through(
        ServerOptions::with_groups(vec![SECP256R1]),
        &pki,
        &pki,
        HOST,
        "verify-full",
    )
    .await;
    assert_offered(&attempt);
    assert_negotiated(&attempt, NamedGroup::secp256r1, Some(NamedGroup::secp256r1));
}

/// The provider change must not weaken verification: under `verify-full` a
/// certificate for another name, or from a CA the URL does not name, ends
/// the handshake on the client.
#[tokio::test]
async fn verify_full_refuses_a_certificate_for_another_name_or_from_another_ca() {
    let other_name = TestPki::new(&["other.vtop.test"]);
    let right_name = TestPki::new(&[HOST]);
    let other_ca = TestPki::new(&[HOST]);
    for (case, server_pki, trusted) in [
        ("a certificate for another name", &other_name, &other_name),
        ("a certificate from another CA", &right_name, &other_ca),
    ] {
        let attempt = connect_through(
            ServerOptions::hybrid(),
            server_pki,
            trusted,
            HOST,
            "verify-full",
        )
        .await;
        assert!(
            attempt.recorded.outcome.is_err(),
            "{case}: the handshake completed: {:?}",
            attempt.recorded.outcome
        );
        let message = attempt.connect.expect_err("the connect cannot succeed");
        assert!(
            message.contains("certificate"),
            "{case}: the connect must fail on the certificate, not on something else: {message}"
        );
    }
}

/// `sslmode=verify-ca` waives the name, not the chain: a certificate from a CA
/// the URL does not name ends the handshake.
#[tokio::test]
async fn verify_ca_refuses_a_certificate_from_another_ca() {
    let server_pki = TestPki::new(&[HOST]);
    let other_ca = TestPki::new(&[HOST]);
    let attempt = connect_through(
        ServerOptions::hybrid(),
        &server_pki,
        &other_ca,
        "127.0.0.1",
        "verify-ca",
    )
    .await;
    assert!(
        attempt.recorded.outcome.is_err(),
        "the handshake completed: {:?}",
        attempt.recorded.outcome
    );
    let message = attempt.connect.expect_err("the connect cannot succeed");
    assert!(
        message.contains("certificate"),
        "the connect must fail on the certificate, not on something else: {message}"
    );
}

/// `sslmode=verify-ca` checks the chain but not the name, and the engine
/// allows it only for a loopback host. sqlx builds that verifier from
/// rustls's process-default provider, which rustls can pick by itself only
/// when one backend is compiled in. With ring and aws-lc-rs both in, the
/// connect panicked ("Could not automatically determine the process-level
/// CryptoProvider"). Now rustls installs its aws-lc-rs default; nothing
/// else in this test binary depends on the process default.
#[tokio::test]
async fn verify_ca_to_a_loopback_server_completes_the_handshake() {
    let pki = TestPki::new(&[HOST]);
    let attempt = connect_through(
        ServerOptions::hybrid(),
        &pki,
        &pki,
        "127.0.0.1",
        "verify-ca",
    )
    .await;
    assert_offered(&attempt);
    assert_eq!(
        attempt.recorded.outcome,
        Ok(Negotiated {
            group: Some(NamedGroup::X25519MLKEM768),
            version: ProtocolVersion::TLSv1_3,
            resumed: false,
        }),
        "the server's record of the handshake (the connect said: {:?})",
        attempt.connect
    );
}
