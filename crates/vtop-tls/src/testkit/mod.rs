//! Test support: see what a TLS client offered and negotiated, including
//! clients whose TLS state VTOP cannot read.
//!
//! - [`TestPki`]: a throwaway certificate authority and a server leaf.
//! - [`RecordingServer`]: a rustls (aws-lc-rs) server on loopback with the
//!   key-exchange groups a test chooses. It records, for each connection,
//!   the groups the ClientHello offered (as rustls parsed them) and the group
//!   and TLS version the handshake settled on, then closes.
//! - [`GroupSniffer`]: a TCP proxy in front of any TLS server. It forwards
//!   bytes unchanged and reads the first, unencrypted, part of each
//!   handshake: the groups and key shares the ClientHello offered, a
//!   HelloRetryRequest, and the group the ServerHello chose (TLS 1.3) or
//!   the ServerKeyExchange named (TLS 1.2). It depends on neither end, so it
//!   is the ground truth for a real MinIO, PostgreSQL or Kafka listener.
//!
//! Both speak PostgreSQL's `SSLRequest` exchange first when asked
//! ([`Preamble::Postgres`]), because a PostgreSQL client starts TLS only
//! after it.
//!
//! Compiled for this crate's tests and, through the `testkit` feature, for
//! other crates' tests. No binary enables it.

mod pki;
mod server;
mod sniffer;
mod wire;

#[cfg(test)]
mod tests;

pub use pki::TestPki;
pub use server::{Negotiated, Recorded, RecordingServer, ServerOptions};
pub use sniffer::{ClientHelloSummary, GroupSniffer, ServerOutcome, Sniffed};

/// What a connection sends before its TLS handshake.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Preamble {
    /// TLS from the first byte.
    None,
    /// PostgreSQL: the client sends an 8-byte `SSLRequest`, the server
    /// answers one byte, `S` to go on with TLS or `N` to refuse.
    Postgres,
}

/// PostgreSQL's `SSLRequest`: length 8, then the request code 80877103.
pub const POSTGRES_SSL_REQUEST: [u8; 8] = [0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f];

/// How long one connection may take before the server or the sniffer gives
/// up on it. A test that hangs fails with a message instead.
pub(crate) const CONNECTION_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);
