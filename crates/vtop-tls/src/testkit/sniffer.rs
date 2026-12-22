//! A TCP proxy that reads the negotiated key-exchange group off the wire.

use std::net::SocketAddr;
use std::sync::{Arc, PoisonError};
use std::time::Duration;

use rustls::{CipherSuite, NamedGroup, ProtocolVersion};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, Mutex, Semaphore};
use tokio::task::JoinHandle;

pub use super::wire::ClientHelloSummary;
use super::wire::{
    client_hello, server_hello, server_key_exchange_group, Item, Reader, HANDSHAKE_CLIENT_HELLO,
    HANDSHAKE_SERVER_HELLO, HANDSHAKE_SERVER_HELLO_DONE, HANDSHAKE_SERVER_KEY_EXCHANGE,
};
use super::{Preamble, CONNECTION_DEADLINE, POSTGRES_SSL_REQUEST};

/// Connections relayed at once. More wait for a slot.
const CONCURRENT_CONNECTIONS: usize = 16;
/// Bytes read from either side at a time.
const RELAY_BUFFER: usize = 16 * 1024;

/// What the server's first flight said.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerOutcome {
    /// The server chose. `group` is the ServerHello's `key_share` group
    /// under TLS 1.3, and the group a TLS 1.2 ECDHE ServerKeyExchange
    /// names. It is `None` for a TLS 1.2 key exchange that names no group
    /// (RSA, or finite-field DHE), and for a resumed TLS 1.2 session, which
    /// has no key exchange.
    Chose {
        version: ProtocolVersion,
        group: Option<NamedGroup>,
        cipher_suite: CipherSuite,
    },
    /// The server sent a plaintext alert instead (40 is handshake_failure,
    /// what a server sends when it shares no group with the client).
    Alert { description: u8 },
    /// A PostgreSQL server answered the `SSLRequest` with `N`.
    PostgresDeclined,
    /// The connection ended, or the bytes stopped making sense, before the
    /// server chose. The text says which.
    Incomplete(String),
}

/// One connection, as the sniffer saw it.
#[derive(Debug, Clone)]
pub struct Sniffed {
    /// What the client's first ClientHello offered, or why it could not be
    /// read.
    pub client_hello: Result<ClientHelloSummary, String>,
    /// The group a HelloRetryRequest asked for, when the server sent one:
    /// the client's first key shares did not include a group the server
    /// would take.
    pub hello_retry_request: Option<NamedGroup>,
    /// What the server chose.
    pub server: ServerOutcome,
}

impl Sniffed {
    /// The group the server chose, if it chose one.
    pub fn group(&self) -> Option<NamedGroup> {
        match &self.server {
            ServerOutcome::Chose { group, .. } => *group,
            _ => None,
        }
    }

    fn unreachable(why: String) -> Self {
        Sniffed {
            client_hello: Err("not read: the server was not reached".to_owned()),
            hello_retry_request: None,
            server: ServerOutcome::Incomplete(why),
        }
    }
}

/// A TCP proxy on 127.0.0.1 in front of `upstream`. It forwards every byte
/// unchanged in both directions, and reports one [`Sniffed`] per
/// connection as soon as both hellos are read, while the connection goes
/// on. Dropping it stops accepting; relayed connections run until either
/// end closes.
pub struct GroupSniffer {
    addr: SocketAddr,
    observations: Mutex<mpsc::UnboundedReceiver<Sniffed>>,
    accept_loop: JoinHandle<()>,
}

impl GroupSniffer {
    /// Listen on an ephemeral loopback port and relay to `upstream`.
    pub async fn start(upstream: SocketAddr, preamble: Preamble) -> std::io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        // One entry per connection a test makes, so unbounded is bounded by
        // the test.
        let (tx, rx) = mpsc::unbounded_channel();
        let slots = Arc::new(Semaphore::new(CONCURRENT_CONNECTIONS));
        let accept_loop = tokio::spawn(async move {
            loop {
                let Ok(permit) = Arc::clone(&slots).acquire_owned().await else {
                    return;
                };
                let Ok((client, _)) = listener.accept().await else {
                    return;
                };
                let tx = tx.clone();
                tokio::spawn(async move {
                    relay(client, upstream, preamble, tx).await;
                    drop(permit);
                });
            }
        });
        Ok(GroupSniffer {
            addr,
            observations: Mutex::new(rx),
            accept_loop,
        })
    }

    /// The address to connect to instead of the server's.
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// The next connection's observation, or `None` if none arrives within
    /// `within`.
    pub async fn next(&self, within: Duration) -> Option<Sniffed> {
        let mut observations = self.observations.lock().await;
        tokio::time::timeout(within, observations.recv())
            .await
            .ok()
            .flatten()
    }
}

impl Drop for GroupSniffer {
    fn drop(&mut self) {
        self.accept_loop.abort();
    }
}

/// The two halves of an observation, filled in by the two directions.
#[derive(Default)]
struct Observation {
    client: Option<Result<ClientHelloSummary, String>>,
    server: Option<(Option<NamedGroup>, ServerOutcome)>,
    sent: bool,
}

/// Send the observation once both halves are in.
fn send_when_complete(
    observation: &std::sync::Mutex<Observation>,
    tx: &mpsc::UnboundedSender<Sniffed>,
) {
    let mut o = observation.lock().unwrap_or_else(PoisonError::into_inner);
    if o.sent || o.client.is_none() || o.server.is_none() {
        return;
    }
    o.sent = true;
    let (Some(client_hello), Some((hello_retry_request, server))) =
        (o.client.take(), o.server.take())
    else {
        return;
    };
    // A test that dropped the sniffer is not reading.
    let _ = tx.send(Sniffed {
        client_hello,
        hello_retry_request,
        server,
    });
}

async fn relay(
    client: TcpStream,
    upstream: SocketAddr,
    preamble: Preamble,
    tx: mpsc::UnboundedSender<Sniffed>,
) {
    let server = match tokio::time::timeout(CONNECTION_DEADLINE, TcpStream::connect(upstream)).await
    {
        Ok(Ok(server)) => server,
        Ok(Err(e)) => {
            let _ = tx.send(Sniffed::unreachable(format!(
                "could not connect to {upstream}: {e}"
            )));
            return;
        }
        Err(_) => {
            let _ = tx.send(Sniffed::unreachable(format!(
                "connecting to {upstream} took longer than {CONNECTION_DEADLINE:?}"
            )));
            return;
        }
    };
    let observation = Arc::new(std::sync::Mutex::new(Observation::default()));
    let (mut client_read, mut client_write) = client.into_split();
    let (mut server_read, mut server_write) = server.into_split();

    let to_server = {
        let observation = Arc::clone(&observation);
        let tx = tx.clone();
        async move {
            let mut side = ClientSide::new(preamble);
            let mut buf = vec![0u8; RELAY_BUFFER];
            loop {
                let n = match client_read.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                // Read before forwarding, so the observation is out before
                // the server can answer.
                if let Some(result) = side.feed(&buf[..n]) {
                    observation
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .client = Some(result);
                    send_when_complete(&observation, &tx);
                }
                if server_write.write_all(&buf[..n]).await.is_err() {
                    break;
                }
            }
            if let Some(result) = side.finish() {
                observation
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .client = Some(result);
                send_when_complete(&observation, &tx);
            }
            // The server may already have closed; nothing is left to tell it.
            let _ = server_write.shutdown().await;
        }
    };
    let to_client = {
        let observation = Arc::clone(&observation);
        async move {
            let mut side = ServerSide::new(preamble);
            let mut buf = vec![0u8; RELAY_BUFFER];
            loop {
                let n = match server_read.read(&mut buf).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => n,
                };
                if let Some(outcome) = side.feed(&buf[..n]) {
                    observation
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .server = Some(outcome);
                    send_when_complete(&observation, &tx);
                }
                if client_write.write_all(&buf[..n]).await.is_err() {
                    break;
                }
            }
            if let Some(outcome) = side.finish() {
                observation
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .server = Some(outcome);
                send_when_complete(&observation, &tx);
            }
            let _ = client_write.shutdown().await;
        }
    };
    tokio::join!(to_server, to_client);
}

/// The client's direction: its first ClientHello.
struct ClientSide {
    reader: Reader,
    preamble_left: usize,
    decided: bool,
}

impl ClientSide {
    fn new(preamble: Preamble) -> Self {
        ClientSide {
            reader: Reader::default(),
            preamble_left: match preamble {
                Preamble::None => 0,
                Preamble::Postgres => POSTGRES_SSL_REQUEST.len(),
            },
            decided: false,
        }
    }

    /// The result, the first time there is one.
    fn feed(&mut self, bytes: &[u8]) -> Option<Result<ClientHelloSummary, String>> {
        if self.decided {
            return None;
        }
        let skip = self.preamble_left.min(bytes.len());
        self.preamble_left -= skip;
        let bytes = &bytes[skip..];
        if bytes.is_empty() {
            return None;
        }
        let mut items = Vec::new();
        let result = match self.reader.feed(bytes, &mut items) {
            Err(why) => Some(Err(format!("the client's bytes: {why}"))),
            Ok(()) => items.into_iter().next().map(|item| match item {
                Item::Handshake {
                    kind: HANDSHAKE_CLIENT_HELLO,
                    body,
                } => client_hello(&body),
                Item::Handshake { kind, .. } => Err(format!(
                    "the client's first handshake message is type {kind}, not a ClientHello"
                )),
                Item::Alert { description } => Err(format!(
                    "the client sent alert {description} before a ClientHello"
                )),
                Item::ChangeCipherSpec => {
                    Err("the client sent a ChangeCipherSpec before a ClientHello".to_owned())
                }
                Item::Encrypted => Err("the client sent encrypted records first".to_owned()),
            }),
        };
        self.decided = result.is_some();
        result
    }

    /// At end of stream: the reason there was no ClientHello, if none was
    /// read.
    fn finish(&mut self) -> Option<Result<ClientHelloSummary, String>> {
        if self.decided {
            return None;
        }
        self.decided = true;
        Some(Err(
            "the client closed before a complete ClientHello".to_owned()
        ))
    }
}

/// The server's direction: its first flight, up to the point where it has
/// chosen a group.
struct ServerSide {
    reader: Reader,
    preamble_pending: bool,
    hello_retry_request: Option<NamedGroup>,
    /// A TLS 1.2 ServerHello's version and suite, until the
    /// ServerKeyExchange names the group.
    tls12: Option<(ProtocolVersion, CipherSuite)>,
    decided: bool,
}

impl ServerSide {
    fn new(preamble: Preamble) -> Self {
        ServerSide {
            reader: Reader::default(),
            preamble_pending: preamble == Preamble::Postgres,
            hello_retry_request: None,
            tls12: None,
            decided: false,
        }
    }

    fn decide(&mut self, outcome: ServerOutcome) -> Option<(Option<NamedGroup>, ServerOutcome)> {
        self.decided = true;
        Some((self.hello_retry_request, outcome))
    }

    /// The HelloRetryRequest group and the outcome, the first time there is
    /// one.
    fn feed(&mut self, bytes: &[u8]) -> Option<(Option<NamedGroup>, ServerOutcome)> {
        if self.decided {
            return None;
        }
        let mut bytes = bytes;
        if self.preamble_pending {
            let (&answer, rest) = bytes.split_first()?;
            self.preamble_pending = false;
            match answer {
                b'S' => bytes = rest,
                b'N' => return self.decide(ServerOutcome::PostgresDeclined),
                other => {
                    return self.decide(ServerOutcome::Incomplete(format!(
                        "the server answered the SSLRequest with {other:#04x}, not S or N"
                    )))
                }
            }
        }
        let mut items = Vec::new();
        if let Err(why) = self.reader.feed(bytes, &mut items) {
            return self.decide(ServerOutcome::Incomplete(format!(
                "the server's bytes: {why}"
            )));
        }
        for item in items {
            match item {
                Item::Handshake {
                    kind: HANDSHAKE_SERVER_HELLO,
                    body,
                } => match server_hello(&body) {
                    Err(why) => return self.decide(ServerOutcome::Incomplete(why)),
                    Ok(hello) if hello.hello_retry_request => {
                        self.hello_retry_request = hello.key_share;
                    }
                    Ok(hello) if hello.version == ProtocolVersion::TLSv1_3 => {
                        return self.decide(ServerOutcome::Chose {
                            version: hello.version,
                            group: hello.key_share,
                            cipher_suite: hello.cipher_suite,
                        });
                    }
                    Ok(hello) => self.tls12 = Some((hello.version, hello.cipher_suite)),
                },
                Item::Handshake {
                    kind: HANDSHAKE_SERVER_KEY_EXCHANGE,
                    body,
                } => {
                    if let Some((version, cipher_suite)) = self.tls12 {
                        return self.decide(ServerOutcome::Chose {
                            version,
                            group: server_key_exchange_group(cipher_suite, &body),
                            cipher_suite,
                        });
                    }
                }
                Item::Handshake {
                    kind: HANDSHAKE_SERVER_HELLO_DONE,
                    ..
                } => {
                    if let Some((version, cipher_suite)) = self.tls12 {
                        return self.decide(ServerOutcome::Chose {
                            version,
                            group: None,
                            cipher_suite,
                        });
                    }
                }
                Item::Handshake { .. } => {}
                // After a TLS 1.2 ServerHello, the server's ChangeCipherSpec
                // comes first only in a resumed session (RFC 5246 section
                // 7.3): ServerHello, ChangeCipherSpec, an encrypted Finished,
                // and no key exchange. A full handshake has been decided by
                // then, at its ServerKeyExchange or ServerHelloDone. Under
                // TLS 1.3 the record is for middlebox compatibility only.
                Item::ChangeCipherSpec => {
                    if let Some((version, cipher_suite)) = self.tls12 {
                        return self.decide(ServerOutcome::Chose {
                            version,
                            group: None,
                            cipher_suite,
                        });
                    }
                }
                Item::Alert { description } => {
                    return self.decide(ServerOutcome::Alert { description })
                }
                Item::Encrypted => {
                    return self.decide(ServerOutcome::Incomplete(
                        "encrypted records before a ServerHello the sniffer could read".to_owned(),
                    ))
                }
            }
        }
        None
    }

    /// At end of stream: what is known, if nothing was decided.
    fn finish(&mut self) -> Option<(Option<NamedGroup>, ServerOutcome)> {
        if self.decided {
            return None;
        }
        let why = if self.preamble_pending {
            "the server closed without answering the SSLRequest"
        } else {
            "the server closed before choosing a group"
        };
        self.decide(ServerOutcome::Incomplete(why.to_owned()))
    }
}

#[cfg(test)]
mod tests {
    use super::super::wire::build;
    use super::*;

    const HANDSHAKE: u8 = 22;

    #[test]
    fn the_server_side_reports_a_retry_then_the_group_it_settled_on() {
        let mut side = ServerSide::new(Preamble::None);
        let hrr = build::record(HANDSHAKE, &build::server_hello(0x0018, true));
        assert_eq!(side.feed(&hrr), None, "a retry is not a decision");
        let hello = build::record(HANDSHAKE, &build::server_hello(0x0018, false));
        let (retry, outcome) = side.feed(&hello).expect("the ServerHello decides");
        assert_eq!(retry, Some(NamedGroup::secp384r1));
        assert_eq!(
            outcome,
            ServerOutcome::Chose {
                version: ProtocolVersion::TLSv1_3,
                group: Some(NamedGroup::secp384r1),
                cipher_suite: CipherSuite::TLS13_AES_256_GCM_SHA384,
            }
        );
        assert_eq!(side.feed(&hello), None, "decided once");
        assert_eq!(side.finish(), None, "decided once");
    }

    /// A resumed TLS 1.2 session: the version and suite, no group, and the
    /// encrypted Finished after the ChangeCipherSpec is not read.
    #[test]
    fn a_resumed_tls12_session_is_reported_with_no_group() {
        let mut side = ServerSide::new(Preamble::None);
        let mut flight = build::record(HANDSHAKE, &build::tls12_server_hello(0xc02f));
        flight.extend_from_slice(&build::record(20, &[1]));
        flight.extend_from_slice(&build::record(HANDSHAKE, &[0xff; 40]));
        let (retry, outcome) = side.feed(&flight).expect("the ChangeCipherSpec decides");
        assert_eq!(retry, None);
        assert_eq!(
            outcome,
            ServerOutcome::Chose {
                version: ProtocolVersion::TLSv1_2,
                group: None,
                cipher_suite: CipherSuite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
            }
        );
    }

    /// Under TLS 1.3 a ChangeCipherSpec between a HelloRetryRequest and
    /// the ServerHello changes nothing: the ServerHello is still read.
    #[test]
    fn a_tls13_change_cipher_spec_after_a_retry_is_stepped_over() {
        let mut side = ServerSide::new(Preamble::None);
        let mut flight = build::record(HANDSHAKE, &build::server_hello(0x0017, true));
        flight.extend_from_slice(&build::record(20, &[1]));
        flight.extend_from_slice(&build::record(
            HANDSHAKE,
            &build::server_hello(0x0017, false),
        ));
        let (retry, outcome) = side.feed(&flight).expect("the ServerHello decides");
        assert_eq!(retry, Some(NamedGroup::secp256r1));
        assert!(
            matches!(
                outcome,
                ServerOutcome::Chose {
                    version: ProtocolVersion::TLSv1_3,
                    group: Some(NamedGroup::secp256r1),
                    ..
                }
            ),
            "{outcome:?}"
        );
    }

    #[test]
    fn a_postgres_refusal_and_a_postgres_yes_are_told_apart() {
        let mut refused = ServerSide::new(Preamble::Postgres);
        assert_eq!(
            refused.feed(b"N"),
            Some((None, ServerOutcome::PostgresDeclined))
        );
        let mut accepted = ServerSide::new(Preamble::Postgres);
        let mut flight = b"S".to_vec();
        flight.extend_from_slice(&build::record(
            HANDSHAKE,
            &build::server_hello(0x11ec, false),
        ));
        let (_, outcome) = accepted.feed(&flight).expect("decided");
        assert!(
            matches!(
                outcome,
                ServerOutcome::Chose {
                    group: Some(NamedGroup::X25519MLKEM768),
                    ..
                }
            ),
            "{outcome:?}"
        );
    }

    #[test]
    fn the_client_side_skips_the_ssl_request_and_reads_the_client_hello() {
        let mut side = ClientSide::new(Preamble::Postgres);
        assert_eq!(side.feed(&POSTGRES_SSL_REQUEST[..5]), None);
        let mut rest = POSTGRES_SSL_REQUEST[5..].to_vec();
        rest.extend_from_slice(&build::record(
            HANDSHAKE,
            &build::client_hello(&[0x001d], &[0x001d]),
        ));
        let summary = side.feed(&rest).expect("decided").expect("a ClientHello");
        assert_eq!(summary.supported_groups, [NamedGroup::X25519]);
        assert_eq!(summary.key_shares, [NamedGroup::X25519]);
    }

    #[test]
    fn a_connection_that_ends_early_says_so() {
        let mut server = ServerSide::new(Preamble::None);
        assert!(matches!(
            server.finish(),
            Some((None, ServerOutcome::Incomplete(why))) if why.contains("before choosing")
        ));
        let mut client = ClientSide::new(Preamble::None);
        assert!(matches!(client.finish(), Some(Err(why)) if why.contains("ClientHello")));
    }
}
