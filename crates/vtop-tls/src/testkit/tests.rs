//! Real handshakes over loopback: a rustls client built on this crate's
//! provider, through a [`GroupSniffer`], to a [`RecordingServer`]. Each
//! test compares three observations that do not depend on each other: the
//! client's own `negotiated_key_exchange_group()`, the server's, and the
//! sniffer's reading of the bytes between them.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use rustls::crypto::aws_lc_rs::kx_group::{SECP256R1, SECP384R1, X25519};
use rustls::crypto::CryptoProvider;
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, HandshakeKind, NamedGroup, ProtocolVersion, SupportedProtocolVersion};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use super::*;
use crate::{crypto_provider_for, KxPolicy};

const WAIT: Duration = Duration::from_secs(10);

const TLS13_ONLY: &[&SupportedProtocolVersion] = &[&rustls::version::TLS13];
const TLS13_AND_12: &[&SupportedProtocolVersion] =
    &[&rustls::version::TLS13, &rustls::version::TLS12];

fn client_config(
    pki: &TestPki,
    provider: Arc<CryptoProvider>,
    versions: &[&'static SupportedProtocolVersion],
) -> Arc<ClientConfig> {
    Arc::new(
        ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(versions)
            .expect("a consistent client config")
            .with_root_certificates(pki.root_store())
            .with_no_client_auth(),
    )
}

/// What a VTOP release before the hybrid group offers: v0.11.2 is rustls
/// 0.23.46 on ring, X25519, P-256, P-384, with one X25519 share.
fn classical_provider() -> Arc<CryptoProvider> {
    Arc::new(CryptoProvider {
        kx_groups: vec![X25519, SECP256R1, SECP384R1],
        ..rustls::crypto::aws_lc_rs::default_provider()
    })
}

/// Handshake as a client; the client's own view of what was negotiated.
async fn handshake(
    addr: SocketAddr,
    config: Arc<ClientConfig>,
) -> Result<(NamedGroup, ProtocolVersion), String> {
    let tcp = TcpStream::connect(addr)
        .await
        .map_err(|e| format!("connect: {e}"))?;
    tls_over(tcp, config).await
}

async fn tls_over(
    tcp: TcpStream,
    config: Arc<ClientConfig>,
) -> Result<(NamedGroup, ProtocolVersion), String> {
    let name = ServerName::try_from("localhost").expect("a valid name");
    let stream = tokio::time::timeout(WAIT, TlsConnector::from(config).connect(name, tcp))
        .await
        .map_err(|_| format!("the client handshake did not finish within {WAIT:?}"))?
        .map_err(|e| e.to_string())?;
    let (_, conn) = stream.get_ref();
    let group = conn
        .negotiated_key_exchange_group()
        .ok_or("the client reports no group")?
        .name();
    let version = conn
        .protocol_version()
        .ok_or("the client reports no version")?;
    Ok((group, version))
}

/// A server, a sniffer in front of it, one client handshake through the
/// sniffer, and all three observations.
async fn through_the_sniffer(
    server: ServerOptions,
    client: (Arc<CryptoProvider>, &[&'static SupportedProtocolVersion]),
) -> (
    Result<(NamedGroup, ProtocolVersion), String>,
    Recorded,
    Sniffed,
) {
    let pki = TestPki::new(&["localhost"]);
    let server = RecordingServer::start(&pki, server).await.unwrap();
    let sniffer = GroupSniffer::start(server.local_addr(), Preamble::None)
        .await
        .unwrap();
    let config = client_config(&pki, client.0, client.1);
    let client_view = handshake(sniffer.local_addr(), config).await;
    let recorded = server
        .next(WAIT)
        .await
        .expect("the server recorded the connection");
    let sniffed = sniffer
        .next(WAIT)
        .await
        .expect("the sniffer reported the connection");
    (client_view, recorded, sniffed)
}

/// What VTOP offers, read off the wire: the hybrid group first, then
/// X25519 and P-256, with key shares for the hybrid group and X25519.
/// rustls's own parse of the same ClientHello (the server's record) agrees.
#[tokio::test]
async fn the_offered_groups_and_key_shares_are_on_the_wire_in_order() {
    let (_, recorded, sniffed) = through_the_sniffer(
        ServerOptions::hybrid(),
        (crypto_provider_for(KxPolicy::Offer), TLS13_ONLY),
    )
    .await;
    let offered = [
        NamedGroup::X25519MLKEM768,
        NamedGroup::X25519,
        NamedGroup::secp256r1,
    ];
    let hello = sniffed
        .client_hello
        .expect("the sniffer read the ClientHello");
    assert_eq!(
        hello.supported_groups, offered,
        "supported_groups on the wire"
    );
    assert_eq!(
        hello.key_shares,
        [NamedGroup::X25519MLKEM768, NamedGroup::X25519],
        "key shares on the wire"
    );
    assert_eq!(
        recorded.offered_groups, offered,
        "supported_groups as the server's rustls parsed them"
    );
    assert_eq!(recorded.server_name.as_deref(), Some("localhost"));
}

/// The sniffer reads the hybrid group from a real handshake, and agrees
/// with both ends.
#[tokio::test]
async fn the_sniffer_reads_the_hybrid_group_from_a_real_handshake() {
    let (client, recorded, sniffed) = through_the_sniffer(
        ServerOptions::hybrid(),
        (crypto_provider_for(KxPolicy::Offer), TLS13_ONLY),
    )
    .await;
    let expected = (NamedGroup::X25519MLKEM768, ProtocolVersion::TLSv1_3);
    assert_eq!(client, Ok(expected), "the client's view");
    assert_eq!(
        recorded.outcome,
        Ok(Negotiated {
            group: Some(expected.0),
            version: expected.1,
            resumed: false,
        }),
        "the server's view"
    );
    assert_eq!(
        sniffed.hello_retry_request, None,
        "no retry: the client sent a hybrid share"
    );
    assert_eq!(
        sniffed.server,
        ServerOutcome::Chose {
            version: ProtocolVersion::TLSv1_3,
            group: Some(NamedGroup::X25519MLKEM768),
            cipher_suite: sniffed_suite(&sniffed),
        },
        "the sniffer's view"
    );
}

fn sniffed_suite(sniffed: &Sniffed) -> rustls::CipherSuite {
    match &sniffed.server {
        ServerOutcome::Chose { cipher_suite, .. } => *cipher_suite,
        other => panic!("the server did not choose: {other:?}"),
    }
}

/// Classical fallback: a server without ML-KEM. VTOP's client completes on
/// X25519 with no HelloRetryRequest, because it sent an X25519 share beside
/// the hybrid one, and the sniffer sees X25519 too.
#[tokio::test]
async fn a_server_without_the_hybrid_group_completes_on_x25519_and_the_sniffer_sees_it() {
    let (client, recorded, sniffed) = through_the_sniffer(
        ServerOptions::classical(),
        (crypto_provider_for(KxPolicy::Offer), TLS13_ONLY),
    )
    .await;
    assert_eq!(client, Ok((NamedGroup::X25519, ProtocolVersion::TLSv1_3)));
    assert_eq!(
        recorded.outcome.map(|n| n.group),
        Ok(Some(NamedGroup::X25519)),
        "the server's view"
    );
    assert_eq!(sniffed.group(), Some(NamedGroup::X25519), "{sniffed:?}");
    assert_eq!(
        sniffed.hello_retry_request, None,
        "the X25519 share made a retry unnecessary: {sniffed:?}"
    );
}

/// The other direction of the same fallback: a client without ML-KEM (a
/// v0.11.2 node) reaches a server that offers the hybrid group first, and
/// they settle on X25519, the group it sent a share for, with no
/// HelloRetryRequest. The server runs this tree's rustls, so a bump that
/// changes how a server picks its group fails here: 0.23.49 ranks P-384
/// above X25519, and would have retried onto it while VTOP offered P-384.
#[tokio::test]
async fn a_client_without_the_hybrid_group_completes_on_x25519() {
    let (client, recorded, sniffed) =
        through_the_sniffer(ServerOptions::hybrid(), (classical_provider(), TLS13_ONLY)).await;
    assert_eq!(client, Ok((NamedGroup::X25519, ProtocolVersion::TLSv1_3)));
    assert_eq!(
        recorded.outcome.map(|n| n.group),
        Ok(Some(NamedGroup::X25519))
    );
    assert_eq!(sniffed.group(), Some(NamedGroup::X25519), "{sniffed:?}");
    assert_eq!(
        sniffed.hello_retry_request, None,
        "the client's X25519 share was taken: {sniffed:?}"
    );
    let hello = sniffed.client_hello.unwrap();
    assert!(
        !hello.supported_groups.contains(&NamedGroup::X25519MLKEM768),
        "the classical client offered the hybrid group: {hello:?}"
    );
}

/// A server that takes none of the client's key shares asks for another
/// with a HelloRetryRequest. The sniffer reports the retry and the group
/// the handshake then settled on: P-256, which VTOP offers without a share.
#[tokio::test]
async fn a_hello_retry_request_is_reported_with_the_group_it_asked_for() {
    let (client, recorded, sniffed) = through_the_sniffer(
        ServerOptions::with_groups(vec![SECP256R1]),
        (crypto_provider_for(KxPolicy::Offer), TLS13_ONLY),
    )
    .await;
    assert_eq!(
        client,
        Ok((NamedGroup::secp256r1, ProtocolVersion::TLSv1_3))
    );
    assert_eq!(
        recorded.outcome.map(|n| n.group),
        Ok(Some(NamedGroup::secp256r1))
    );
    assert_eq!(sniffed.hello_retry_request, Some(NamedGroup::secp256r1));
    assert_eq!(sniffed.group(), Some(NamedGroup::secp256r1), "{sniffed:?}");
}

/// TLS 1.2 has no hybrid group. The sniffer reads the group from the
/// ServerKeyExchange: X25519, the first group in VTOP's list that TLS 1.2
/// can use.
#[tokio::test]
async fn a_tls12_server_negotiates_a_classical_group_and_the_sniffer_reads_it() {
    let (client, recorded, sniffed) = through_the_sniffer(
        ServerOptions::hybrid().versions(&[&rustls::version::TLS12]),
        (crypto_provider_for(KxPolicy::Offer), TLS13_AND_12),
    )
    .await;
    assert_eq!(client, Ok((NamedGroup::X25519, ProtocolVersion::TLSv1_2)));
    assert_eq!(
        recorded.outcome,
        Ok(Negotiated {
            group: Some(NamedGroup::X25519),
            version: ProtocolVersion::TLSv1_2,
            resumed: false,
        })
    );
    match sniffed.server {
        ServerOutcome::Chose { version, group, .. } => {
            assert_eq!(version, ProtocolVersion::TLSv1_2);
            assert_eq!(group, Some(NamedGroup::X25519));
        }
        other => panic!("the sniffer saw no choice: {other:?}"),
    }
}

/// A resumed TLS 1.2 session, from a real client and server: the second
/// connection with the same client config resumes the first's session, so
/// the server sends ServerHello, ChangeCipherSpec and an encrypted Finished,
/// with no key exchange. The sniffer reports TLS 1.2 and the first
/// connection's suite with no group, as the client does, rather than
/// reading the encrypted Finished as a handshake message.
#[tokio::test]
async fn a_resumed_tls12_session_is_reported_with_no_group() {
    let pki = TestPki::new(&["localhost"]);
    let server = RecordingServer::start(
        &pki,
        ServerOptions::hybrid().versions(&[&rustls::version::TLS12]),
    )
    .await
    .unwrap();
    let sniffer = GroupSniffer::start(server.local_addr(), Preamble::None)
        .await
        .unwrap();
    let config = client_config(&pki, crypto_provider_for(KxPolicy::Offer), TLS13_AND_12);
    let mut clients = Vec::new();
    let mut recorded = Vec::new();
    let mut sniffed = Vec::new();
    for _ in 0..2 {
        let tcp = TcpStream::connect(sniffer.local_addr()).await.unwrap();
        let name = ServerName::try_from("localhost").expect("a valid name");
        let mut stream = tokio::time::timeout(
            WAIT,
            TlsConnector::from(Arc::clone(&config)).connect(name, tcp),
        )
        .await
        .expect("the client handshake finished in time")
        .expect("the client handshake completed");
        let (_, conn) = stream.get_ref();
        clients.push((
            conn.handshake_kind(),
            conn.negotiated_key_exchange_group().map(|g| g.name()),
        ));
        stream.shutdown().await.ok();
        recorded.push(
            server
                .next(WAIT)
                .await
                .expect("the server recorded the connection")
                .outcome,
        );
        sniffed.push(
            sniffer
                .next(WAIT)
                .await
                .expect("the sniffer reported the connection"),
        );
    }
    assert_eq!(
        clients,
        [
            (Some(HandshakeKind::Full), Some(NamedGroup::X25519)),
            (Some(HandshakeKind::Resumed), None),
        ],
        "the client's view: a full handshake, then a resumed one"
    );
    assert_eq!(
        recorded,
        [
            Ok(Negotiated {
                group: Some(NamedGroup::X25519),
                version: ProtocolVersion::TLSv1_2,
                resumed: false,
            }),
            Ok(Negotiated {
                group: None,
                version: ProtocolVersion::TLSv1_2,
                resumed: true,
            }),
        ],
        "the server's view: the resumed session succeeded, with no key exchange"
    );
    let cipher_suite = sniffed_suite(&sniffed[0]);
    assert_eq!(
        sniffed[0].server,
        ServerOutcome::Chose {
            version: ProtocolVersion::TLSv1_2,
            group: Some(NamedGroup::X25519),
            cipher_suite,
        }
    );
    assert_eq!(
        sniffed[1].server,
        ServerOutcome::Chose {
            version: ProtocolVersion::TLSv1_2,
            group: None,
            cipher_suite,
        },
        "the resumed session, as the sniffer saw it"
    );
}

/// A client that requires the hybrid group, against a server without it:
/// the handshake fails on both ends, and the sniffer sees the server's
/// handshake_failure alert. This is what a `require` setting will rest on.
#[tokio::test]
async fn requiring_the_hybrid_group_refuses_a_classical_server() {
    let (client, recorded, sniffed) = through_the_sniffer(
        ServerOptions::classical(),
        (crypto_provider_for(KxPolicy::Require), TLS13_ONLY),
    )
    .await;
    let refused = client.expect_err("the client must not complete");
    assert!(refused.contains("HandshakeFailure"), "client: {refused}");
    let server_error = recorded.outcome.expect_err("the server must not complete");
    assert!(
        server_error.contains("NoKxGroupsInCommon"),
        "server: {server_error}"
    );
    assert_eq!(
        recorded.offered_groups,
        [NamedGroup::X25519MLKEM768],
        "the requiring client offers the hybrid group alone"
    );
    assert_eq!(sniffed.server, ServerOutcome::Alert { description: 40 });
}

/// The PostgreSQL preamble: the client asks for TLS with an SSLRequest,
/// the server answers `S`, and the handshake follows. Both the sniffer and
/// the server step over the preamble and read the same group.
#[tokio::test]
async fn the_postgres_ssl_request_is_answered_and_stepped_over() {
    let pki = TestPki::new(&["localhost"]);
    let server = RecordingServer::start(&pki, ServerOptions::hybrid().postgres())
        .await
        .unwrap();
    let sniffer = GroupSniffer::start(server.local_addr(), Preamble::Postgres)
        .await
        .unwrap();
    let mut tcp = TcpStream::connect(sniffer.local_addr()).await.unwrap();
    tcp.write_all(&POSTGRES_SSL_REQUEST).await.unwrap();
    let mut answer = [0u8; 1];
    tcp.read_exact(&mut answer).await.unwrap();
    assert_eq!(&answer, b"S", "the server agrees to TLS");
    let client = tls_over(
        tcp,
        client_config(&pki, crypto_provider_for(KxPolicy::Offer), TLS13_ONLY),
    )
    .await;
    assert_eq!(
        client,
        Ok((NamedGroup::X25519MLKEM768, ProtocolVersion::TLSv1_3))
    );
    let recorded = server.next(WAIT).await.expect("recorded");
    assert_eq!(
        recorded.outcome.map(|n| n.group),
        Ok(Some(NamedGroup::X25519MLKEM768))
    );
    let sniffed = sniffer.next(WAIT).await.expect("sniffed");
    assert_eq!(
        sniffed.group(),
        Some(NamedGroup::X25519MLKEM768),
        "{sniffed:?}"
    );
    assert!(sniffed.client_hello.is_ok(), "{sniffed:?}");
}

/// A sniffer whose server is not listening reports that, instead of
/// hanging or reporting a group.
#[tokio::test]
async fn a_sniffer_in_front_of_nothing_says_so() {
    // Not a port that was bound and released: the system can give it to the
    // sniffer, or to the server of another test. It never gives out port 1.
    let closed = "127.0.0.1:1".parse().unwrap();
    let sniffer = GroupSniffer::start(closed, Preamble::None).await.unwrap();
    let _client = TcpStream::connect(sniffer.local_addr()).await.unwrap();
    let sniffed = sniffer.next(WAIT).await.expect("a report");
    assert_eq!(sniffed.group(), None);
    assert!(
        matches!(&sniffed.server, ServerOutcome::Incomplete(why) if why.contains("could not connect")),
        "{sniffed:?}"
    );
}
