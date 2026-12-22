//! The S3 client built with VTOP's rustls provider: what it negotiates is
//! counted, and nothing an endpoint can see changed. Each case runs the
//! backend `build_backend` returns, or two bare clients that differ only in
//! `vtop_upload::tls::install`, against a real TLS listener on loopback.
//!
//! The proxy and private-CA cases are in tests/store_identity.rs, which runs
//! the same with and without the provider. A build without
//! `--cfg aws_sdk_unstable` has tests/s3_tls_build.rs instead of this file.
#![cfg(vtop_s3_explicit_tls)]

mod tls_support;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use aws_sdk_s3::Client;
use aws_smithy_types::error::display::DisplayErrorContext;
use rustls::crypto::aws_lc_rs::kx_group::{SECP256R1, X25519};
use rustls::{CipherSuite, NamedGroup, ProtocolVersion, SignatureScheme};
use tls_support::{backend, connections, in_child, one_request, series};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::LazyConfigAcceptor;
use vtop_tls::testkit::{
    GroupSniffer, Negotiated, Preamble, RecordingServer, ServerOptions, TestPki,
};
use vtop_upload::s3_native::request_timeouts;
use vtop_upload::tls::{install, S3TlsMode};

/// Two clients for `endpoint`, alike but for `install`: the SDK's default
/// client, and the one VTOP uploads with.
async fn sdk_and_vtop_clients(endpoint: &str) -> [(&'static str, Client); 2] {
    let shared = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .region("us-east-1")
        .endpoint_url(endpoint)
        .timeout_config(request_timeouts(30))
        .load()
        .await;
    let builder = aws_sdk_s3::config::Builder::from(&shared).force_path_style(true);
    let vtop = install(builder.clone(), S3TlsMode::Offer);
    [
        ("SDK default", Client::from_conf(builder.build())),
        ("VTOP", Client::from_conf(vtop.build())),
    ]
}

/// One HEAD, which the caller expects to fail: the whole error chain.
async fn failed_head(client: &Client) -> String {
    let error = client
        .head_object()
        .bucket("b")
        .key("key")
        .send()
        .await
        .expect_err("nothing here answers a HEAD");
    DisplayErrorContext(&error).to_string()
}

/// The backend against a server with `options`: the server saw every
/// connection settle on `group`, and the process counted exactly those
/// connections, under `label`. The request itself fails, because the
/// recording server closes after the handshake.
async fn negotiates(
    pki: TestPki,
    options: ServerOptions,
    group: NamedGroup,
    version: ProtocolVersion,
    label: &str,
) {
    let server = RecordingServer::start(&pki, options).await.unwrap();
    let result = one_request(&format!("https://{}", server.local_addr())).await;
    assert!(result.is_err(), "no HTTP server answered: {result:?}");
    let seen = connections(&server).await;
    assert!(!seen.is_empty(), "the client never connected");
    for connection in &seen {
        assert_eq!(
            connection.outcome,
            Ok(Negotiated {
                group: Some(group),
                version,
                resumed: false
            })
        );
    }
    let expected = BTreeMap::from([(label.to_owned(), seen.len() as u64)]);
    assert_eq!(
        series(),
        expected,
        "one count per connection, no other series"
    );
}

/// C1.
#[test]
fn a_hybrid_endpoint_is_counted_as_hybrid() {
    in_child("a_hybrid_endpoint_is_counted_as_hybrid", |pki, _| {
        negotiates(
            pki,
            ServerOptions::hybrid(),
            NamedGroup::X25519MLKEM768,
            ProtocolVersion::TLSv1_3,
            "s3 tls13 x25519mlkem768",
        )
    });
}

/// C2. An endpoint without the hybrid group still works, and the count says
/// that the group was classical.
#[test]
fn a_classical_endpoint_is_counted_as_classical() {
    in_child(
        "a_classical_endpoint_is_counted_as_classical",
        |pki, logs| async move {
            negotiates(
                pki,
                ServerOptions::with_groups(vec![X25519, SECP256R1]),
                NamedGroup::X25519,
                ProtocolVersion::TLSv1_3,
                "s3 tls13 x25519",
            )
            .await;
            assert_eq!(
                logs.lines_with("TLS negotiated"),
                [
                    "INFO S3 TLS negotiated tls=TLSv1.3 group=X25519: the endpoint did not choose \
                     the hybrid group"
                ]
            );
        },
    );
}

/// The same for an endpoint that stops at TLS 1.2, which rustls completes
/// through another call.
#[test]
fn a_tls12_endpoint_is_counted_as_tls12() {
    in_child("a_tls12_endpoint_is_counted_as_tls12", |pki, _| {
        negotiates(
            pki,
            ServerOptions::with_groups(vec![SECP256R1]).versions(&[&rustls::version::TLS12]),
            NamedGroup::secp256r1,
            ProtocolVersion::TLSv1_2,
            "s3 tls12 secp256r1",
        )
    });
}

/// What a ClientHello offers, as rustls parses it.
#[derive(Debug, PartialEq)]
struct Offer {
    cipher_suites: Vec<CipherSuite>,
    groups: Vec<NamedGroup>,
    signature_schemes: Vec<SignatureScheme>,
    alpn: Vec<Vec<u8>>,
    server_name: Option<String>,
}

/// The ClientHello of the next connection to `listener`, which is then
/// dropped.
async fn next_offer(listener: &TcpListener) -> Offer {
    let start = tokio::time::timeout(Duration::from_secs(20), async {
        let (tcp, _) = listener.accept().await.unwrap();
        LazyConfigAcceptor::new(rustls::server::Acceptor::default(), tcp)
            .await
            .unwrap()
    })
    .await
    .expect("no ClientHello arrived");
    let hello = start.client_hello();
    Offer {
        cipher_suites: hello.cipher_suites().to_vec(),
        groups: hello.named_groups().unwrap().to_vec(),
        signature_schemes: hello.signature_schemes().to_vec(),
        alpn: hello
            .alpn()
            .map(|protocols| protocols.map(<[u8]>::to_vec).collect())
            .unwrap_or_default(),
        server_name: hello.server_name().map(str::to_owned),
    }
}

/// C3 and C4. The backend's ClientHello offers what the SDK's default client
/// offers: the same cipher suites, groups, signature schemes and protocols in
/// the same order. The groups, rustls's default list, and the suites, the
/// SDK's seven, are also written out, so a change of either is seen here even
/// if it reaches both clients.
#[test]
fn the_client_hello_offers_what_the_sdk_default_client_offers() {
    in_child(
        "the_client_hello_offers_what_the_sdk_default_client_offers",
        |_, _| async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            // By name, so that the hello carries one.
            let port = listener.local_addr().unwrap().port();
            let endpoint = format!("https://localhost:{port}");
            let [(_, sdk), _] = sdk_and_vtop_clients(&endpoint).await;
            let (sdk, _) = tokio::join!(next_offer(&listener), failed_head(&sdk));
            let (vtop, _) = tokio::join!(next_offer(&listener), one_request(&endpoint));
            assert_eq!(vtop, sdk);

            let default_groups: Vec<NamedGroup> = rustls::crypto::aws_lc_rs::default_provider()
                .kx_groups
                .iter()
                .map(|group| group.name())
                .collect();
            assert_eq!(vtop.groups, default_groups);
            assert_eq!(
                vtop.groups,
                [
                    NamedGroup::X25519MLKEM768,
                    NamedGroup::secp384r1,
                    NamedGroup::X25519,
                    NamedGroup::secp256r1,
                ]
            );
            assert_eq!(
                vtop.cipher_suites,
                [
                    CipherSuite::TLS13_AES_256_GCM_SHA384,
                    CipherSuite::TLS13_AES_128_GCM_SHA256,
                    CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
                    CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
                    CipherSuite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
                    CipherSuite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
                    CipherSuite::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
                    // Not a suite: how rustls signals secure renegotiation.
                    CipherSuite::TLS_EMPTY_RENEGOTIATION_INFO_SCSV,
                ]
            );
            assert_eq!(vtop.alpn, [b"h2".to_vec(), b"http/1.1".to_vec()]);
            assert_eq!(vtop.server_name.as_deref(), Some("localhost"));
        },
    );
}

/// C3 again, for the key shares, which rustls's parse does not show.
#[test]
fn the_key_shares_are_those_of_the_sdk_default_client() {
    in_child(
        "the_key_shares_are_those_of_the_sdk_default_client",
        |pki, _| async move {
            let server = RecordingServer::start(&pki, ServerOptions::hybrid())
                .await
                .unwrap();
            let sniffer = GroupSniffer::start(server.local_addr(), Preamble::None)
                .await
                .unwrap();
            let endpoint = format!("https://{}", sniffer.local_addr());
            for (which, client) in sdk_and_vtop_clients(&endpoint).await {
                failed_head(&client).await;
                let seen = sniffer.next(Duration::from_secs(10)).await.unwrap();
                assert_eq!(
                    seen.client_hello.unwrap().key_shares,
                    [NamedGroup::X25519MLKEM768, NamedGroup::secp384r1],
                    "{which}"
                );
            }
        },
    );
}

/// Serve each connection to `listener` with `answer`.
fn serve<F, Fut>(listener: TcpListener, answer: F) -> tokio::task::JoinHandle<()>
where
    F: Fn(TcpStream) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    tokio::spawn(async move {
        loop {
            let (tcp, _) = listener.accept().await.unwrap();
            tokio::spawn(answer(tcp));
        }
    })
}

/// Read and drop everything until the client goes away.
async fn drain(mut tcp: TcpStream) {
    let _ = tokio::io::copy(&mut tcp, &mut tokio::io::sink()).await;
}

/// C5. An endpoint that accepts the connection and never answers the
/// ClientHello: the connect timeout covers the TLS handshake too, and
/// nothing is counted.
#[test]
fn a_silent_endpoint_fails_within_the_connect_timeout() {
    in_child(
        "a_silent_endpoint_fails_within_the_connect_timeout",
        |_, _| async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let endpoint = format!("https://{}", listener.local_addr().unwrap());
            let server = serve(listener, drain);
            // The backend's fixed 10 s, on the one attempt a case makes. The
            // request deadline, the next bound, is 300 s.
            let started = Instant::now();
            let result = one_request(&endpoint).await;
            let took = started.elapsed();
            assert!(result.is_err(), "nothing answered: {result:?}");
            assert!(
                (Duration::from_secs(9)..Duration::from_secs(20)).contains(&took),
                "gave up after {took:?}, not at the 10 s connect timeout"
            );
            assert_eq!(series(), BTreeMap::new());
            server.abort();
        },
    );
}

/// Read one TLS record, answer it with a fatal `handshake_failure` alert.
async fn refuse_handshake(mut tcp: TcpStream) {
    let mut header = [0u8; 5];
    if tcp.read_exact(&mut header).await.is_err() {
        return;
    }
    let mut record = vec![0u8; usize::from(u16::from_be_bytes([header[3], header[4]]))];
    if tcp.read_exact(&mut record).await.is_err() {
        return;
    }
    const ALERT: [u8; 7] = [21, 3, 3, 0, 2, 2, 40];
    if tcp.write_all(&ALERT).await.is_ok() {
        drain(tcp).await;
    }
}

/// The two clients fail alike against `addr`, with `cause` in the error, and
/// so does the backend; nothing is counted.
async fn fails_as_the_sdk_client_does(addr: SocketAddr, cause: &str) {
    let endpoint = format!("https://{addr}");
    let [(_, sdk), (_, vtop)] = sdk_and_vtop_clients(&endpoint).await;
    let (sdk, vtop) = (failed_head(&sdk).await, failed_head(&vtop).await);
    assert_eq!(vtop, sdk);
    assert!(vtop.contains(cause), "the cause is not named: {vtop}");
    let error = one_request(&endpoint).await.unwrap_err().to_string();
    assert!(error.contains(cause), "the cause is not named: {error}");
    assert_eq!(series(), BTreeMap::new());
}

/// C6. An endpoint that refuses the handshake with an alert.
#[test]
fn a_refused_handshake_fails_as_with_the_sdk_default_client() {
    in_child(
        "a_refused_handshake_fails_as_with_the_sdk_default_client",
        |_, _| async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server = serve(listener, refuse_handshake);
            fails_as_the_sdk_client_does(addr, "HandshakeFailure").await;
            server.abort();
        },
    );
}

/// C7. An endpoint nothing listens on.
#[test]
fn a_closed_port_fails_as_with_the_sdk_default_client() {
    in_child(
        "a_closed_port_fails_as_with_the_sdk_default_client",
        |_, _| async {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            drop(listener);
            fails_as_the_sdk_client_does(addr, "onnection refused").await;
        },
    );
}

/// The line that says which client a backend uploads with, and with what. The
/// release and image checks look for its `provider=explicit(aws-lc-rs)`.
#[test]
fn the_backend_logs_the_client_it_built() {
    in_child(
        "the_backend_logs_the_client_it_built",
        |_, logs| async move {
            backend("https://127.0.0.1:1").await;
            assert_eq!(
                logs.lines_with("S3 TLS"),
                [
                    "INFO S3 TLS: provider=explicit(aws-lc-rs) groups=[X25519MLKEM768, secp384r1, \
                     X25519, secp256r1] ciphers=7 versions=1.2+1.3 roots=system proxy=env \
                     record_group=true require_post_quantum=false"
                ]
            );
        },
    );
}
