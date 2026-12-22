//! A TLS server that records what each handshake offered and negotiated.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use rustls::crypto::{CryptoProvider, SupportedKxGroup};
use rustls::{HandshakeKind, NamedGroup, ProtocolVersion, ServerConfig, SupportedProtocolVersion};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Mutex, Semaphore};
use tokio::task::JoinHandle;
use tokio_rustls::LazyConfigAcceptor;

use super::{Preamble, TestPki, CONNECTION_DEADLINE, POSTGRES_SSL_REQUEST};
use crate::{kx_groups, KxPolicy};

/// Connections served at once. More wait for a slot.
const CONCURRENT_CONNECTIONS: usize = 16;
/// Records kept until a test reads them. A connection whose record does not
/// fit waits for one to be read.
const RECORDS_QUEUED: usize = 64;

/// How a [`RecordingServer`] handshakes.
#[derive(Clone)]
pub struct ServerOptions {
    /// Key-exchange groups the server accepts, most preferred first.
    pub kx_groups: Vec<&'static dyn SupportedKxGroup>,
    /// Protocol versions the server accepts.
    pub versions: Vec<&'static SupportedProtocolVersion>,
    /// What comes before the handshake.
    pub preamble: Preamble,
}

impl ServerOptions {
    /// VTOP's own offer ([`KxPolicy::Offer`]): the hybrid group first, TLS
    /// 1.3 and, when rustls's `tls12` feature is on, TLS 1.2.
    pub fn hybrid() -> Self {
        Self::with_groups(kx_groups(KxPolicy::Offer))
    }

    /// A server without ML-KEM: X25519, P-256 and P-384, what a ring-based
    /// rustls or an OpenSSL older than 3.5 accepts.
    pub fn classical() -> Self {
        use rustls::crypto::aws_lc_rs::kx_group::{SECP256R1, SECP384R1, X25519};
        Self::with_groups(vec![X25519, SECP256R1, SECP384R1])
    }

    /// Exactly these groups, TLS 1.3 and (with `tls12`) TLS 1.2, no preamble.
    pub fn with_groups(kx_groups: Vec<&'static dyn SupportedKxGroup>) -> Self {
        ServerOptions {
            kx_groups,
            versions: rustls::ALL_VERSIONS.to_vec(),
            preamble: Preamble::None,
        }
    }

    /// The same, answering a PostgreSQL `SSLRequest` first.
    pub fn postgres(mut self) -> Self {
        self.preamble = Preamble::Postgres;
        self
    }

    /// The same, accepting only these protocol versions.
    pub fn versions(mut self, versions: &[&'static SupportedProtocolVersion]) -> Self {
        self.versions = versions.to_vec();
        self
    }
}

/// What a handshake settled on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Negotiated {
    /// The key-exchange group. `None` only for a resumed TLS 1.2 session,
    /// which has no key exchange; every other completed handshake has one.
    pub group: Option<NamedGroup>,
    pub version: ProtocolVersion,
    /// The handshake resumed an earlier session.
    pub resumed: bool,
}

/// One connection, as the server saw it.
#[derive(Debug, Clone)]
pub struct Recorded {
    /// The `supported_groups` of the ClientHello, in the client's order, as
    /// rustls parsed them. Empty when no ClientHello arrived.
    pub offered_groups: Vec<NamedGroup>,
    /// The SNI name, if the client sent one.
    pub server_name: Option<String>,
    /// The handshake's result: what it settled on, or why it failed.
    pub outcome: Result<Negotiated, String>,
}

/// A rustls server on 127.0.0.1 that records each handshake and then
/// closes the connection (after a `close_notify`). Dropping it stops it.
pub struct RecordingServer {
    addr: SocketAddr,
    records: Mutex<mpsc::Receiver<Recorded>>,
    accept_loop: JoinHandle<()>,
}

impl RecordingServer {
    /// Listen on an ephemeral loopback port, presenting `pki`'s leaf.
    pub async fn start(pki: &TestPki, options: ServerOptions) -> std::io::Result<Self> {
        let provider = Arc::new(CryptoProvider {
            kx_groups: options.kx_groups.clone(),
            ..rustls::crypto::aws_lc_rs::default_provider()
        });
        let config = ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&options.versions)
            .map_err(std::io::Error::other)?
            .with_no_client_auth()
            .with_single_cert(pki.chain(), pki.key())
            .map_err(std::io::Error::other)?;
        let config = Arc::new(config);
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let (tx, rx) = mpsc::channel(RECORDS_QUEUED);
        let slots = Arc::new(Semaphore::new(CONCURRENT_CONNECTIONS));
        let preamble = options.preamble;
        let accept_loop = tokio::spawn(async move {
            loop {
                let Ok(permit) = Arc::clone(&slots).acquire_owned().await else {
                    return;
                };
                let Ok((tcp, _)) = listener.accept().await else {
                    return;
                };
                let config = Arc::clone(&config);
                let tx = tx.clone();
                tokio::spawn(async move {
                    let recorded =
                        match tokio::time::timeout(CONNECTION_DEADLINE, serve(tcp, config, preamble))
                            .await
                        {
                            Ok(recorded) => recorded,
                            Err(_) => Recorded {
                                offered_groups: Vec::new(),
                                server_name: None,
                                outcome: Err(format!(
                                    "the connection did not finish its handshake within {CONNECTION_DEADLINE:?}"
                                )),
                            },
                        };
                    // A test that stopped reading has dropped the server;
                    // the record has nowhere to go.
                    let _ = tx.send(recorded).await;
                    drop(permit);
                });
            }
        });
        Ok(RecordingServer {
            addr,
            records: Mutex::new(rx),
            accept_loop,
        })
    }

    /// The address to connect to.
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// The next connection's record, or `None` if none arrives within
    /// `within`.
    pub async fn next(&self, within: Duration) -> Option<Recorded> {
        let mut records = self.records.lock().await;
        tokio::time::timeout(within, records.recv())
            .await
            .ok()
            .flatten()
    }
}

impl Drop for RecordingServer {
    fn drop(&mut self) {
        self.accept_loop.abort();
    }
}

async fn serve(mut tcp: TcpStream, config: Arc<ServerConfig>, preamble: Preamble) -> Recorded {
    let failed = |why: String| Recorded {
        offered_groups: Vec::new(),
        server_name: None,
        outcome: Err(why),
    };
    if preamble == Preamble::Postgres {
        if let Err(why) = answer_ssl_request(&mut tcp).await {
            return failed(why);
        }
    }
    let start = match LazyConfigAcceptor::new(rustls::server::Acceptor::default(), tcp).await {
        Ok(start) => start,
        Err(e) => return failed(format!("reading the ClientHello: {e}")),
    };
    let hello = start.client_hello();
    let offered_groups = hello.named_groups().map(<[_]>::to_vec).unwrap_or_default();
    let server_name = hello.server_name().map(str::to_owned);
    let outcome = match start.into_stream(config).await {
        Ok(mut stream) => {
            let (_, conn) = stream.get_ref();
            let resumed = conn.handshake_kind() == Some(HandshakeKind::Resumed);
            let negotiated = match (
                conn.negotiated_key_exchange_group(),
                conn.protocol_version(),
            ) {
                (Some(group), Some(version)) => Ok(Negotiated {
                    group: Some(group.name()),
                    version,
                    resumed,
                }),
                (None, Some(ProtocolVersion::TLSv1_2)) if resumed => Ok(Negotiated {
                    group: None,
                    version: ProtocolVersion::TLSv1_2,
                    resumed,
                }),
                (group, version) => Err(format!(
                    "the handshake completed but rustls reports group {:?} and version {version:?}",
                    group.map(|g| g.name())
                )),
            };
            // The record is already decided; a client that has gone away
            // without reading the close_notify changes nothing.
            let _ = stream.shutdown().await;
            negotiated
        }
        Err(e) => Err(e.to_string()),
    };
    Recorded {
        offered_groups,
        server_name,
        outcome,
    }
}

/// Read PostgreSQL's `SSLRequest` and answer `S`.
async fn answer_ssl_request(tcp: &mut TcpStream) -> Result<(), String> {
    let mut request = [0u8; 8];
    tcp.read_exact(&mut request)
        .await
        .map_err(|e| format!("reading the SSLRequest: {e}"))?;
    if request != POSTGRES_SSL_REQUEST {
        return Err(format!(
            "expected the PostgreSQL SSLRequest {POSTGRES_SSL_REQUEST:02x?}, got {request:02x?}"
        ));
    }
    tcp.write_all(b"S")
        .await
        .map_err(|e| format!("answering the SSLRequest: {e}"))
}
