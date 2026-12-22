//! Real handshakes over loopback with a client built on an observed provider,
//! and what each adds to `vtop_tls_handshakes_total`.
//!
//! The counters are the process's, so the tests that handshake run one at a
//! time ([`one_at_a_time`]) and compare every series before and after: a
//! count under a wrong label fails as well as a missing one.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use prometheus::core::Collector;
use prometheus::TextEncoder;
use rustls::crypto::aws_lc_rs::kx_group::{SECP256R1, SECP384R1, X25519, X25519MLKEM768};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, HandshakeKind, ServerConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::MutexGuard;
use tokio_rustls::client::TlsStream;
use tokio_rustls::{TlsAcceptor, TlsConnector};

use super::*;
use crate::testkit::{
    GroupSniffer, Negotiated, Preamble, Recorded, RecordingServer, ServerOptions, Sniffed, TestPki,
};
use crate::{kx_groups, KxPolicy};

const WAIT: Duration = Duration::from_secs(10);
const NAME: &str = "localhost";

/// Held by every test that completes an exchange.
async fn one_at_a_time() -> MutexGuard<'static, ()> {
    static TURN: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    TURN.lock().await
}

/// Every series of `vtop_tls_handshakes_total`, as `peer tls_version group`.
fn series() -> BTreeMap<String, u64> {
    let families: Vec<_> = metrics::stats()
        .handshakes
        .collect()
        .into_iter()
        .filter(|family| !family.get_metric().is_empty())
        .collect();
    let text = TextEncoder::new().encode_to_string(&families).unwrap();
    text.lines()
        .filter(|line| !line.starts_with('#'))
        .map(|line| {
            let (labels, count) = line.rsplit_once(' ').unwrap();
            let value = |name: &str| {
                let (_, rest) = labels.split_once(&format!("{name}=\"")).unwrap();
                rest.split_once('"').unwrap().0.to_owned()
            };
            let key = [value("peer"), value("tls_version"), value("group")].join(" ");
            (key, count.parse().unwrap())
        })
        .collect()
}

/// The series that grew since `before`, and by how much.
fn added_since(before: &BTreeMap<String, u64>) -> Vec<(String, u64)> {
    series()
        .into_iter()
        .map(|(key, now)| {
            let was = before.get(&key).copied().unwrap_or(0);
            (key, now - was)
        })
        .filter(|(_, added)| *added > 0)
        .collect()
}

fn once(key: &str) -> Vec<(String, u64)> {
    vec![(key.to_owned(), 1)]
}

fn with_groups(groups: Vec<&'static dyn SupportedKxGroup>) -> CryptoProvider {
    CryptoProvider {
        kx_groups: groups,
        ..rustls::crypto::aws_lc_rs::default_provider()
    }
}

/// VTOP's own offer: X25519 comes straight after the hybrid group, so the
/// ClientHello carries a key share for both.
fn vtop_offer() -> CryptoProvider {
    with_groups(kx_groups(KxPolicy::Offer))
}

/// What the S3 client offers: rustls's aws-lc-rs default. Its first classical
/// group is P-384, so that is the second key share, not X25519.
fn sdk_offer() -> CryptoProvider {
    rustls::crypto::aws_lc_rs::default_provider()
}

fn client(pki: &TestPki, base: CryptoProvider, peer: Peer) -> Arc<ClientConfig> {
    Arc::new(
        ClientConfig::builder_with_provider(Arc::new(observed_provider(base, peer)))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(pki.root_store())
            .with_no_client_auth(),
    )
}

async fn connect(
    addr: SocketAddr,
    config: &Arc<ClientConfig>,
) -> Result<TlsStream<TcpStream>, String> {
    let tcp = TcpStream::connect(addr).await.map_err(|e| e.to_string())?;
    let name = ServerName::try_from(NAME).unwrap();
    tokio::time::timeout(
        WAIT,
        TlsConnector::from(Arc::clone(config)).connect(name, tcp),
    )
    .await
    .map_err(|_| format!("the handshake did not finish within {WAIT:?}"))?
    .map_err(|e| e.to_string())
}

/// One handshake: the client's result, and the server's and the wire's view.
struct Handshake {
    client: Result<(), String>,
    recorded: Recorded,
    sniffed: Sniffed,
    added: Vec<(String, u64)>,
}

async fn handshake(pki: &TestPki, server: ServerOptions, base: CryptoProvider) -> Handshake {
    let server = RecordingServer::start(pki, server).await.unwrap();
    let sniffer = GroupSniffer::start(server.local_addr(), Preamble::None)
        .await
        .unwrap();
    let config = client(pki, base, Peer::S3);
    let before = series();
    let client = connect(sniffer.local_addr(), &config).await.map(drop);
    let recorded = server.next(WAIT).await.expect("the server's record");
    let sniffed = sniffer.next(WAIT).await.expect("the sniffer's record");
    Handshake {
        client,
        recorded,
        sniffed,
        added: added_since(&before),
    }
}

fn settled_on(group: NamedGroup, version: ProtocolVersion) -> Result<Negotiated, String> {
    Ok(Negotiated {
        group: Some(group),
        version,
        resumed: false,
    })
}

/// O1. The server takes the hybrid share: one count, on the hybrid group.
#[tokio::test]
async fn a_hybrid_handshake_is_counted_once() {
    let _turn = one_at_a_time().await;
    let pki = TestPki::new(&[NAME]);
    let seen = handshake(&pki, ServerOptions::hybrid(), vtop_offer()).await;
    seen.client.unwrap();
    assert_eq!(
        seen.recorded.outcome,
        settled_on(NamedGroup::X25519MLKEM768, ProtocolVersion::TLSv1_3)
    );
    assert_eq!(seen.added, once("s3 tls13 x25519mlkem768"));
}

/// O2. The server takes the X25519 half of the hybrid share, which rustls
/// completes through `complete_hybrid_component`: one count, on X25519.
#[tokio::test]
async fn the_classical_half_of_a_hybrid_share_is_counted_as_classical() {
    let _turn = one_at_a_time().await;
    let pki = TestPki::new(&[NAME]);
    let server = ServerOptions::with_groups(vec![X25519, SECP256R1]);
    let seen = handshake(&pki, server, vtop_offer()).await;
    seen.client.unwrap();
    let hello = seen.sniffed.client_hello.unwrap();
    assert_eq!(
        hello.key_shares,
        [NamedGroup::X25519MLKEM768, NamedGroup::X25519]
    );
    assert_eq!(
        seen.sniffed.hello_retry_request, None,
        "completed on the first ClientHello's share"
    );
    assert_eq!(
        seen.recorded.outcome,
        settled_on(NamedGroup::X25519, ProtocolVersion::TLSv1_3)
    );
    assert_eq!(seen.added, once("s3 tls13 x25519"));
}

/// O2, for the S3 client's own offer. It has no X25519 share in its first
/// ClientHello, so the same server asks for one with a HelloRetryRequest: two
/// exchanges started, one completed, one count.
#[tokio::test]
async fn an_x25519_server_is_counted_once_for_the_sdk_offer_too() {
    let _turn = one_at_a_time().await;
    let pki = TestPki::new(&[NAME]);
    let server = ServerOptions::with_groups(vec![X25519, SECP256R1]);
    let seen = handshake(&pki, server, sdk_offer()).await;
    seen.client.unwrap();
    assert_eq!(
        seen.sniffed.hello_retry_request,
        Some(NamedGroup::X25519),
        "the first ClientHello has no X25519 share"
    );
    assert_eq!(seen.added, once("s3 tls13 x25519"));
}

/// O3. A HelloRetryRequest to a group with no share at all: the exchange that
/// was started and dropped is not counted, the one that completed is.
#[tokio::test]
async fn a_hello_retry_request_is_counted_once() {
    let _turn = one_at_a_time().await;
    let pki = TestPki::new(&[NAME]);
    let server = ServerOptions::with_groups(vec![SECP256R1]);
    let seen = handshake(&pki, server, vtop_offer()).await;
    seen.client.unwrap();
    assert_eq!(
        seen.sniffed.hello_retry_request,
        Some(NamedGroup::secp256r1)
    );
    assert_eq!(seen.added, once("s3 tls13 secp256r1"));
}

/// O4. TLS 1.2 completes through `complete_for_tls_version`: one count, under
/// its own version.
#[tokio::test]
async fn a_tls12_handshake_is_counted_as_tls12() {
    let _turn = one_at_a_time().await;
    let pki = TestPki::new(&[NAME]);
    let server = ServerOptions::with_groups(vec![X25519]).versions(&[&rustls::version::TLS12]);
    let seen = handshake(&pki, server, vtop_offer()).await;
    seen.client.unwrap();
    assert_eq!(
        seen.recorded.outcome,
        settled_on(NamedGroup::X25519, ProtocolVersion::TLSv1_2)
    );
    assert_eq!(seen.added, once("s3 tls12 x25519"));
}

/// A server that answers each byte with the same byte, on one connection for
/// as long as the client keeps it. The recording server closes after the
/// handshake, so it can show neither reuse nor resumption.
async fn echo_server(
    pki: &TestPki,
    versions: &[&'static SupportedProtocolVersion],
) -> (SocketAddr, tokio::task::JoinHandle<()>) {
    let config = ServerConfig::builder_with_provider(Arc::new(sdk_offer()))
        .with_protocol_versions(versions)
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(pki.chain(), pki.key())
        .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        loop {
            let (tcp, _) = listener.accept().await.unwrap();
            let acceptor = acceptor.clone();
            tokio::spawn(async move {
                let mut tls = acceptor.accept(tcp).await.unwrap();
                while let Ok(byte) = tls.read_u8().await {
                    if tls.write_u8(byte).await.is_err() || tls.flush().await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    (addr, task)
}

/// Three requests over one connection. The answers also deliver the server's
/// session tickets, which a later connection resumes with.
async fn three_requests(stream: &mut TlsStream<TcpStream>) {
    for byte in 1..=3 {
        stream.write_u8(byte).await.unwrap();
        stream.flush().await.unwrap();
        assert_eq!(stream.read_u8().await.unwrap(), byte);
    }
}

/// O5. A connection is counted once, not once per request, and a second
/// connection is a second count: a resumed TLS 1.3 session still makes a key
/// exchange.
#[tokio::test]
async fn a_connection_is_counted_once_and_a_tls13_resumption_again() {
    let _turn = one_at_a_time().await;
    let pki = TestPki::new(&[NAME]);
    let (addr, server) = echo_server(&pki, &[&rustls::version::TLS13]).await;
    let config = client(&pki, sdk_offer(), Peer::S3);
    let before = series();
    let mut first = connect(addr, &config).await.unwrap();
    three_requests(&mut first).await;
    assert_eq!(added_since(&before), once("s3 tls13 x25519mlkem768"));

    let mut second = connect(addr, &config).await.unwrap();
    three_requests(&mut second).await;
    assert_eq!(
        second.get_ref().1.handshake_kind(),
        Some(HandshakeKind::Resumed)
    );
    assert_eq!(
        added_since(&before),
        [("s3 tls13 x25519mlkem768".to_owned(), 2)]
    );
    server.abort();
}

/// A resumed TLS 1.2 session makes no key exchange, so it adds nothing.
#[tokio::test]
async fn a_tls12_resumption_is_not_counted() {
    let _turn = one_at_a_time().await;
    let pki = TestPki::new(&[NAME]);
    let (addr, server) = echo_server(&pki, &[&rustls::version::TLS12]).await;
    let config = client(&pki, with_groups(vec![X25519]), Peer::S3);
    let before = series();
    let mut first = connect(addr, &config).await.unwrap();
    three_requests(&mut first).await;
    let mut second = connect(addr, &config).await.unwrap();
    three_requests(&mut second).await;
    assert_eq!(
        second.get_ref().1.handshake_kind(),
        Some(HandshakeKind::Resumed)
    );
    assert_eq!(added_since(&before), once("s3 tls12 x25519"));
    server.abort();
}

/// O6. What a count does not say: a certificate for another name fails the
/// connection. Under TLS 1.3 the exchange has completed by then and is
/// counted; under TLS 1.2 rustls checks the certificate first and it is not.
/// If a rustls bump moves either check, this says so.
#[tokio::test]
async fn a_refused_certificate_is_counted_under_tls13_only() {
    let _turn = one_at_a_time().await;
    let pki = TestPki::new(&["other.test"]);
    for (version, added) in [
        (&rustls::version::TLS13, once("s3 tls13 x25519")),
        (&rustls::version::TLS12, vec![]),
    ] {
        let server = ServerOptions::with_groups(vec![X25519]).versions(&[version]);
        let seen = handshake(&pki, server, vtop_offer()).await;
        let refused = seen.client.unwrap_err();
        assert!(
            refused.contains("invalid peer certificate"),
            "{:?}: refused for its certificate, not for: {refused}",
            version.version
        );
        assert_eq!(seen.added, added, "{:?}", version.version);
    }
}

/// A server group whose key share has lost its last byte.
#[derive(Debug)]
struct TruncatedShare(&'static dyn SupportedKxGroup);

impl SupportedKxGroup for TruncatedShare {
    fn start(&self) -> Result<Box<dyn ActiveKeyExchange>, Error> {
        self.0.start()
    }

    fn start_and_complete(&self, peer_pub_key: &[u8]) -> Result<CompletedKeyExchange, Error> {
        let mut completed = self.0.start_and_complete(peer_pub_key)?;
        completed.pub_key.pop();
        Ok(completed)
    }

    fn ffdhe_group(&self) -> Option<FfdheGroup<'static>> {
        None
    }

    fn name(&self) -> NamedGroup {
        self.0.name()
    }

    fn usable_for_version(&self, version: ProtocolVersion) -> bool {
        self.0.usable_for_version(version)
    }
}

/// O7. A malformed key share fails the exchange, and a failed exchange is not
/// counted: for the whole hybrid share, and for its classical half.
#[tokio::test]
async fn a_failed_key_exchange_is_not_counted() {
    let _turn = one_at_a_time().await;
    let pki = TestPki::new(&[NAME]);
    let broken: [&'static dyn SupportedKxGroup; 2] = [
        Box::leak(Box::new(TruncatedShare(X25519MLKEM768))),
        Box::leak(Box::new(TruncatedShare(X25519))),
    ];
    for group in broken {
        let server = ServerOptions::with_groups(vec![group]).versions(&[&rustls::version::TLS13]);
        let seen = handshake(&pki, server, vtop_offer()).await;
        let refused = seen.client.unwrap_err();
        assert!(
            refused.contains("InvalidKeyShare"),
            "{:?}: refused for its key share, not for: {refused}",
            group.name()
        );
        assert_eq!(
            seen.sniffed.group(),
            Some(group.name()),
            "the server chose the group under test"
        );
        assert!(
            seen.added.is_empty(),
            "{:?} was counted: {:?}",
            group.name(),
            seen.added
        );
    }
}

/// O8. The wrapped provider offers the same groups in the same order with the
/// same properties, and leaves the rest of the provider alone. Wrapping the
/// same provider again makes no new wrapper.
#[tokio::test]
async fn an_observed_provider_offers_what_its_base_offers() {
    let _turn = one_at_a_time().await;
    let mut base = with_groups(rustls::crypto::aws_lc_rs::ALL_KX_GROUPS.to_vec());
    // Not the default's, so a wrapper that fell back to it would show.
    base.cipher_suites.reverse();
    let observed = observed_provider(base.clone(), Peer::S3);
    let names = |provider: &CryptoProvider| -> Vec<NamedGroup> {
        provider.kx_groups.iter().map(|g| g.name()).collect()
    };
    assert_eq!(names(&observed), names(&base));
    assert_eq!(observed.cipher_suites, base.cipher_suites);
    assert_eq!(observed.fips(), base.fips());
    for (observed, base) in observed.kx_groups.iter().zip(&base.kx_groups) {
        let name = base.name();
        assert_eq!(observed.fips(), base.fips(), "{name:?}");
        assert_eq!(format!("{observed:?}"), format!("{base:?}"), "{name:?}");
        for version in [ProtocolVersion::TLSv1_2, ProtocolVersion::TLSv1_3] {
            assert_eq!(
                observed.usable_for_version(version),
                base.usable_for_version(version),
                "{name:?} under {version:?}"
            );
        }
        // rustls finds the classical half of a hybrid share by these.
        let (observed, base) = (observed.start().unwrap(), base.start().unwrap());
        assert_eq!(observed.group(), base.group());
        assert_eq!(
            observed.hybrid_component().map(|(group, _)| group),
            base.hybrid_component().map(|(group, _)| group),
            "{name:?}"
        );
    }

    let made = || wrappers().lock().unwrap().len();
    let before = made();
    let again = observed_provider(base.clone(), Peer::S3);
    assert_eq!(
        made(),
        before,
        "the same provider and peer reuse the wrappers"
    );
    assert_eq!(names(&again), names(&base));
    observed_provider(base.clone(), Peer::KafkaProbe);
    assert_eq!(
        made(),
        before + base.kx_groups.len(),
        "another peer's wrappers are its own"
    );
}

/// Two backends' groups of one name keep their own implementations: the memo
/// must not hand out a wrapper around the wrong one.
#[tokio::test]
async fn a_wrapper_is_never_shared_by_two_implementations_of_one_group() {
    let _turn = one_at_a_time().await;
    let broken: &'static dyn SupportedKxGroup = Box::leak(Box::new(TruncatedShare(X25519)));
    let peer_share = X25519.start().unwrap().pub_key().to_vec();
    let share_len = |group: &'static dyn SupportedKxGroup| {
        observed_provider(with_groups(vec![group]), Peer::S3).kx_groups[0]
            .start_and_complete(&peer_share)
            .unwrap()
            .pub_key
            .len()
    };
    assert_eq!((share_len(X25519), share_len(broken)), (32, 31));
}

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Each version and group is logged the first time only, at INFO, and a
/// classical result says that the hybrid group was on offer. When it was not,
/// the line does not claim the server passed it over.
#[tokio::test]
async fn each_version_and_group_is_logged_once() {
    let _turn = one_at_a_time().await;
    // Another test may have made these exchanges first.
    logged().lock().unwrap().clear();
    let captured = Captured::default();
    let writer = captured.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || writer.clone())
        .with_ansi(false)
        .without_time()
        .with_target(false)
        .finish();
    // The client runs on this test's own thread, so a thread's subscriber
    // sees its lines.
    let _logs = tracing::subscriber::set_default(subscriber);
    let pki = TestPki::new(&[NAME]);
    let tls12 = || ServerOptions::with_groups(vec![X25519]).versions(&[&rustls::version::TLS12]);
    let p384 = || ServerOptions::with_groups(vec![SECP384R1]);
    for _ in 0..2 {
        for (server, offer) in [
            (ServerOptions::hybrid(), sdk_offer()),
            (p384(), sdk_offer()),
            (tls12(), with_groups(vec![X25519])),
        ] {
            handshake(&pki, server, offer).await.client.unwrap();
        }
    }
    let text = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
    let lines: Vec<&str> = text
        .lines()
        .map(str::trim)
        .filter(|line| line.contains("TLS negotiated"))
        .collect();
    assert_eq!(
        lines,
        [
            "INFO S3 TLS negotiated tls=TLSv1.3 group=X25519MLKEM768",
            "INFO S3 TLS negotiated tls=TLSv1.3 group=secp384r1: the endpoint did not choose \
             the hybrid group",
            "INFO S3 TLS negotiated tls=TLSv1.2 group=X25519",
        ]
    );
}
