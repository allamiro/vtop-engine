//! Reading the unencrypted start of a TLS handshake off the wire.
//!
//! Everything here reads bytes a peer chose, so every length is checked
//! before it is used and nothing indexes past what arrived. A malformed or
//! unexpected flight is reported, never a panic.

use rustls::{CipherSuite, NamedGroup, ProtocolVersion};

/// A TLS record's header: type, version, length.
const RECORD_HEADER: usize = 5;
/// The largest record a peer may send (RFC 8446 section 5.2: 2^14 plus
/// 256 bytes of expansion; RFC 5246 allows 2048). Anything larger is not
/// TLS.
const MAX_RECORD: usize = (1 << 14) + 2048;
/// The most handshake bytes kept while waiting for a message to complete.
/// A ClientHello with a hybrid key share is about 1.3 KB; a TLS 1.2 server
/// flight with a long certificate chain fits comfortably.
const MAX_HANDSHAKE_BUFFER: usize = 1 << 18;

const CONTENT_CHANGE_CIPHER_SPEC: u8 = 20;
const CONTENT_ALERT: u8 = 21;
const CONTENT_HANDSHAKE: u8 = 22;
const CONTENT_APPLICATION_DATA: u8 = 23;

pub(crate) const HANDSHAKE_CLIENT_HELLO: u8 = 1;
pub(crate) const HANDSHAKE_SERVER_HELLO: u8 = 2;
pub(crate) const HANDSHAKE_SERVER_KEY_EXCHANGE: u8 = 12;
pub(crate) const HANDSHAKE_SERVER_HELLO_DONE: u8 = 14;

const EXTENSION_SUPPORTED_GROUPS: u16 = 0x000a;
const EXTENSION_SUPPORTED_VERSIONS: u16 = 0x002b;
const EXTENSION_KEY_SHARE: u16 = 0x0033;

/// The ServerHello random that marks a HelloRetryRequest (RFC 8446
/// section 4.1.3): SHA-256 of "HelloRetryRequest".
pub(crate) const HELLO_RETRY_REQUEST_RANDOM: [u8; 32] = [
    0xcf, 0x21, 0xad, 0x74, 0xe5, 0x9a, 0x61, 0x11, 0xbe, 0x1d, 0x8c, 0x02, 0x1e, 0x65, 0xb8, 0x91,
    0xc2, 0xa2, 0x11, 0x16, 0x7a, 0xbb, 0x8c, 0x5e, 0x07, 0x9e, 0x09, 0xe2, 0xc8, 0xa8, 0x33, 0x9c,
];

/// One thing read from a direction of a connection.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Item {
    /// A complete handshake message: its type and body.
    Handshake { kind: u8, body: Vec<u8> },
    /// A plaintext alert: its description (the level is not kept).
    Alert { description: u8 },
    /// A ChangeCipherSpec record.
    ChangeCipherSpec,
    /// An encrypted record: application data, or under TLS 1.2 any record
    /// after the sender's ChangeCipherSpec.
    Encrypted,
}

/// Reassembles records, and handshake messages across records, from one
/// direction of a connection.
#[derive(Default)]
pub(crate) struct Reader {
    records: Vec<u8>,
    handshake: Vec<u8>,
    /// A TLS 1.2 ServerHello has gone by, so a ChangeCipherSpec from this
    /// side means what follows is encrypted.
    tls12_server_hello: bool,
    /// Past a TLS 1.2 ChangeCipherSpec: every record is encrypted,
    /// whatever its content type (the Finished is a handshake record).
    /// Under TLS 1.3 a ChangeCipherSpec is only for middlebox
    /// compatibility and can come between a HelloRetryRequest and a
    /// plaintext ServerHello, so it does not switch this on.
    encrypted: bool,
}

impl Reader {
    /// Take in the next bytes; append every complete item to `out`.
    pub(crate) fn feed(&mut self, bytes: &[u8], out: &mut Vec<Item>) -> Result<(), String> {
        self.records.extend_from_slice(bytes);
        loop {
            let Some(header) = self.records.get(..RECORD_HEADER) else {
                return Ok(());
            };
            let kind = header[0];
            let length = usize::from(u16::from_be_bytes([header[3], header[4]]));
            if !(CONTENT_CHANGE_CIPHER_SPEC..=CONTENT_APPLICATION_DATA).contains(&kind) {
                return Err(format!("not a TLS record: content type {kind}"));
            }
            if header[1] != 3 {
                return Err(format!(
                    "not a TLS record: version {:#04x}{:02x}",
                    header[1], header[2]
                ));
            }
            if length > MAX_RECORD {
                return Err(format!(
                    "a TLS record of {length} bytes, over the {MAX_RECORD}-byte limit"
                ));
            }
            if self.records.len() < RECORD_HEADER + length {
                return Ok(());
            }
            let fragment: Vec<u8> = self.records[RECORD_HEADER..RECORD_HEADER + length].to_vec();
            self.records.drain(..RECORD_HEADER + length);
            if self.encrypted {
                out.push(Item::Encrypted);
                continue;
            }
            match kind {
                CONTENT_HANDSHAKE => {
                    self.handshake.extend_from_slice(&fragment);
                    if self.handshake.len() > MAX_HANDSHAKE_BUFFER {
                        return Err(format!(
                            "over {MAX_HANDSHAKE_BUFFER} bytes of handshake without a complete message"
                        ));
                    }
                    self.drain_handshake(out)?;
                }
                CONTENT_ALERT => out.push(Item::Alert {
                    description: fragment.get(1).copied().unwrap_or(0),
                }),
                CONTENT_CHANGE_CIPHER_SPEC => {
                    out.push(Item::ChangeCipherSpec);
                    self.encrypted = self.tls12_server_hello;
                }
                _ => out.push(Item::Encrypted),
            }
        }
    }

    fn drain_handshake(&mut self, out: &mut Vec<Item>) -> Result<(), String> {
        while let Some(header) = self.handshake.get(..4) {
            let kind = header[0];
            let length = u32::from_be_bytes([0, header[1], header[2], header[3]]) as usize;
            if length > MAX_HANDSHAKE_BUFFER {
                return Err(format!(
                    "a handshake message of {length} bytes, over the {MAX_HANDSHAKE_BUFFER}-byte limit"
                ));
            }
            if self.handshake.len() < 4 + length {
                break;
            }
            let body = self.handshake[4..4 + length].to_vec();
            self.handshake.drain(..4 + length);
            if kind == HANDSHAKE_SERVER_HELLO {
                self.tls12_server_hello = server_hello(&body).is_ok_and(|hello| {
                    !hello.hello_retry_request && hello.version != ProtocolVersion::TLSv1_3
                });
            }
            out.push(Item::Handshake { kind, body });
        }
        Ok(())
    }
}

/// A bounds-checked reader over a message body.
struct Cursor<'a> {
    rest: &'a [u8],
}

impl<'a> Cursor<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Cursor { rest: bytes }
    }

    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        if self.rest.len() < n {
            return None;
        }
        let (head, tail) = self.rest.split_at(n);
        self.rest = tail;
        Some(head)
    }

    fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|b| b[0])
    }

    fn u16(&mut self) -> Option<u16> {
        self.take(2).map(|b| u16::from_be_bytes([b[0], b[1]]))
    }

    /// A vector with a one-byte length.
    fn vec8(&mut self) -> Option<&'a [u8]> {
        let n = self.u8()?;
        self.take(usize::from(n))
    }

    /// A vector with a two-byte length.
    fn vec16(&mut self) -> Option<&'a [u8]> {
        let n = self.u16()?;
        self.take(usize::from(n))
    }

    fn is_empty(&self) -> bool {
        self.rest.is_empty()
    }
}

/// Each extension of a hello, as (type, data). `None` when the list is
/// malformed.
fn extensions(cursor: &mut Cursor<'_>) -> Option<Vec<(u16, Vec<u8>)>> {
    if cursor.is_empty() {
        return Some(Vec::new());
    }
    let mut list = Cursor::new(cursor.vec16()?);
    let mut found = Vec::new();
    while !list.is_empty() {
        let kind = list.u16()?;
        let data = list.vec16()?;
        found.push((kind, data.to_vec()));
    }
    Some(found)
}

fn u16_list(bytes: &[u8]) -> Option<Vec<u16>> {
    let (pairs, odd) = bytes.as_chunks::<2>();
    if !odd.is_empty() {
        return None;
    }
    Some(pairs.iter().map(|&pair| u16::from_be_bytes(pair)).collect())
}

/// What a ClientHello offered for key exchange.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientHelloSummary {
    /// The `supported_groups` extension, in the client's order of
    /// preference.
    pub supported_groups: Vec<NamedGroup>,
    /// The groups the `key_share` extension carries a share for, in order.
    pub key_shares: Vec<NamedGroup>,
}

/// Parse a ClientHello body.
pub(crate) fn client_hello(body: &[u8]) -> Result<ClientHelloSummary, String> {
    let malformed = || "a malformed ClientHello".to_owned();
    let mut c = Cursor::new(body);
    c.u16().ok_or_else(malformed)?; // legacy_version
    c.take(32).ok_or_else(malformed)?; // random
    c.vec8().ok_or_else(malformed)?; // legacy_session_id
    c.vec16().ok_or_else(malformed)?; // cipher_suites
    c.vec8().ok_or_else(malformed)?; // legacy_compression_methods
    let mut groups = ClientHelloSummary {
        supported_groups: Vec::new(),
        key_shares: Vec::new(),
    };
    for (kind, data) in extensions(&mut c).ok_or_else(malformed)? {
        match kind {
            EXTENSION_SUPPORTED_GROUPS => {
                let mut d = Cursor::new(&data);
                let list = u16_list(d.vec16().ok_or_else(malformed)?).ok_or_else(malformed)?;
                groups.supported_groups = list.into_iter().map(NamedGroup::from).collect();
            }
            EXTENSION_KEY_SHARE => {
                let mut d = Cursor::new(&data);
                let mut shares = Cursor::new(d.vec16().ok_or_else(malformed)?);
                while !shares.is_empty() {
                    let group = shares.u16().ok_or_else(malformed)?;
                    shares.vec16().ok_or_else(malformed)?;
                    groups.key_shares.push(NamedGroup::from(group));
                }
            }
            _ => {}
        }
    }
    Ok(groups)
}

/// What a ServerHello (or HelloRetryRequest) said.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ServerHello {
    pub(crate) hello_retry_request: bool,
    /// `supported_versions` when present (TLS 1.3), else the legacy version.
    pub(crate) version: ProtocolVersion,
    pub(crate) cipher_suite: CipherSuite,
    /// The `key_share` group: the server's share in a ServerHello, the
    /// group it asks for in a HelloRetryRequest.
    pub(crate) key_share: Option<NamedGroup>,
}

/// Parse a ServerHello body.
pub(crate) fn server_hello(body: &[u8]) -> Result<ServerHello, String> {
    let malformed = || "a malformed ServerHello".to_owned();
    let mut c = Cursor::new(body);
    let legacy_version = c.u16().ok_or_else(malformed)?;
    let random = c.take(32).ok_or_else(malformed)?;
    c.vec8().ok_or_else(malformed)?; // legacy_session_id_echo
    let cipher_suite = c.u16().ok_or_else(malformed)?;
    c.u8().ok_or_else(malformed)?; // legacy_compression_method
    let mut hello = ServerHello {
        hello_retry_request: random == HELLO_RETRY_REQUEST_RANDOM,
        version: ProtocolVersion::from(legacy_version),
        cipher_suite: CipherSuite::from(cipher_suite),
        key_share: None,
    };
    for (kind, data) in extensions(&mut c).ok_or_else(malformed)? {
        let mut d = Cursor::new(&data);
        match kind {
            EXTENSION_SUPPORTED_VERSIONS => {
                hello.version = ProtocolVersion::from(d.u16().ok_or_else(malformed)?);
            }
            EXTENSION_KEY_SHARE => {
                hello.key_share = Some(NamedGroup::from(d.u16().ok_or_else(malformed)?));
            }
            _ => {}
        }
    }
    Ok(hello)
}

/// The group a TLS 1.2 ServerKeyExchange names, when the ServerHello chose
/// an ECDHE suite and the message is over a named curve (RFC 8422 section
/// 5.4: curve type 3, then the group). `None` for any other key exchange.
///
/// The suite decides how the body is read, not the body: a DHE
/// ServerKeyExchange starts with the prime's length, and a 768-byte prime
/// (FFDHE6144) begins `0x03 0x00`, which would otherwise read as a named
/// curve. ECDHE_PSK suites put an identity hint first, so only the
/// ECDHE_ECDSA and ECDHE_RSA suites are read.
pub(crate) fn server_key_exchange_group(suite: CipherSuite, body: &[u8]) -> Option<NamedGroup> {
    const NAMED_CURVE: u8 = 3;
    let ecdhe = suite.as_str().is_some_and(|name| {
        name.starts_with("TLS_ECDHE_ECDSA_") || name.starts_with("TLS_ECDHE_RSA_")
    });
    if !ecdhe {
        return None;
    }
    let mut c = Cursor::new(body);
    if c.u8()? != NAMED_CURVE {
        return None;
    }
    c.u16().map(NamedGroup::from)
}

#[cfg(test)]
pub(crate) mod build {
    //! Handshake bytes for the parser's own tests.

    use super::*;

    pub(crate) fn record(kind: u8, fragment: &[u8]) -> Vec<u8> {
        let mut out = vec![kind, 3, 3];
        out.extend_from_slice(&(fragment.len() as u16).to_be_bytes());
        out.extend_from_slice(fragment);
        out
    }

    pub(crate) fn handshake(kind: u8, body: &[u8]) -> Vec<u8> {
        let mut out = vec![kind];
        out.extend_from_slice(&(body.len() as u32).to_be_bytes()[1..]);
        out.extend_from_slice(body);
        out
    }

    fn extension(kind: u16, data: &[u8]) -> Vec<u8> {
        let mut out = kind.to_be_bytes().to_vec();
        out.extend_from_slice(&(data.len() as u16).to_be_bytes());
        out.extend_from_slice(data);
        out
    }

    fn vec16(data: &[u8]) -> Vec<u8> {
        let mut out = (data.len() as u16).to_be_bytes().to_vec();
        out.extend_from_slice(data);
        out
    }

    /// A TLS 1.3 ServerHello (or, with `retry`, a HelloRetryRequest)
    /// choosing `group`.
    pub(crate) fn server_hello(group: u16, retry: bool) -> Vec<u8> {
        let mut body = vec![3, 3];
        if retry {
            body.extend_from_slice(&HELLO_RETRY_REQUEST_RANDOM);
        } else {
            body.extend_from_slice(&[7; 32]);
        }
        body.push(0); // empty session id
        body.extend_from_slice(&0x1302u16.to_be_bytes());
        body.push(0);
        let mut exts = extension(EXTENSION_SUPPORTED_VERSIONS, &0x0304u16.to_be_bytes());
        let share = if retry {
            group.to_be_bytes().to_vec()
        } else {
            let mut share = group.to_be_bytes().to_vec();
            share.extend_from_slice(&vec16(&[9; 32]));
            share
        };
        exts.extend_from_slice(&extension(EXTENSION_KEY_SHARE, &share));
        body.extend_from_slice(&vec16(&exts));
        handshake(HANDSHAKE_SERVER_HELLO, &body)
    }

    /// A TLS 1.2 ServerHello choosing `suite`: no supported_versions
    /// extension, so the legacy version stands.
    pub(crate) fn tls12_server_hello(suite: u16) -> Vec<u8> {
        let mut body = vec![3, 3];
        body.extend_from_slice(&[7; 32]);
        body.push(0); // empty session id
        body.extend_from_slice(&suite.to_be_bytes());
        body.push(0);
        body.extend_from_slice(&vec16(&[]));
        handshake(HANDSHAKE_SERVER_HELLO, &body)
    }

    /// A ClientHello offering `groups` with key shares for `shares`.
    pub(crate) fn client_hello(groups: &[u16], shares: &[u16]) -> Vec<u8> {
        let mut body = vec![3, 3];
        body.extend_from_slice(&[1; 32]);
        body.push(0);
        body.extend_from_slice(&vec16(&0x1301u16.to_be_bytes()));
        body.extend_from_slice(&[1, 0]);
        let list: Vec<u8> = groups.iter().flat_map(|g| g.to_be_bytes()).collect();
        let mut exts = extension(EXTENSION_SUPPORTED_GROUPS, &vec16(&list));
        let entries: Vec<u8> = shares
            .iter()
            .flat_map(|g| {
                let mut entry = g.to_be_bytes().to_vec();
                entry.extend_from_slice(&vec16(&[5; 32]));
                entry
            })
            .collect();
        exts.extend_from_slice(&extension(EXTENSION_KEY_SHARE, &vec16(&entries)));
        body.extend_from_slice(&vec16(&exts));
        handshake(HANDSHAKE_CLIENT_HELLO, &body)
    }
}

#[cfg(test)]
mod tests {
    use super::build;
    use super::*;

    fn items(bytes: &[u8], chunk: usize) -> Result<Vec<Item>, String> {
        let mut reader = Reader::default();
        let mut out = Vec::new();
        for piece in bytes.chunks(chunk) {
            reader.feed(piece, &mut out)?;
        }
        Ok(out)
    }

    #[test]
    fn a_server_hello_split_at_every_byte_reads_the_same() {
        let flight = build::record(CONTENT_HANDSHAKE, &build::server_hello(0x11ec, false));
        let whole = items(&flight, flight.len()).unwrap();
        assert_eq!(whole.len(), 1);
        for chunk in 1..flight.len() {
            assert_eq!(items(&flight, chunk).unwrap(), whole, "chunks of {chunk}");
        }
        let Item::Handshake { kind, body } = &whole[0] else {
            panic!("{whole:?}")
        };
        assert_eq!(*kind, HANDSHAKE_SERVER_HELLO);
        let hello = server_hello(body).unwrap();
        assert_eq!(
            hello,
            ServerHello {
                hello_retry_request: false,
                version: ProtocolVersion::TLSv1_3,
                cipher_suite: CipherSuite::TLS13_AES_256_GCM_SHA384,
                key_share: Some(NamedGroup::X25519MLKEM768),
            }
        );
    }

    /// A handshake message split over two records, and two messages in one
    /// record, both come out whole.
    #[test]
    fn handshake_messages_are_reassembled_across_and_within_records() {
        let hrr = build::server_hello(0x0018, true);
        let hello = build::server_hello(0x0018, false);
        let mut both = hrr.clone();
        both.extend_from_slice(&hello);
        let (first, second) = both.split_at(hrr.len() / 2);
        let mut flight = build::record(CONTENT_HANDSHAKE, first);
        flight.extend_from_slice(&build::record(CONTENT_CHANGE_CIPHER_SPEC, &[1]));
        flight.extend_from_slice(&build::record(CONTENT_HANDSHAKE, second));
        let out = items(&flight, 7).unwrap();
        let hellos: Vec<ServerHello> = out
            .iter()
            .filter(|item| **item != Item::ChangeCipherSpec)
            .map(|item| match item {
                Item::Handshake { body, .. } => server_hello(body).unwrap(),
                other => {
                    panic!("a TLS 1.3 ChangeCipherSpec left the ServerHello unread: {other:?}")
                }
            })
            .collect();
        assert_eq!(hellos.len(), 2, "{out:?}");
        assert!(hellos[0].hello_retry_request);
        assert_eq!(hellos[0].key_share, Some(NamedGroup::secp384r1));
        assert!(!hellos[1].hello_retry_request);
        assert_eq!(hellos[1].key_share, Some(NamedGroup::secp384r1));
    }

    #[test]
    fn a_client_hello_lists_its_groups_and_key_shares_in_order() {
        let hello = build::client_hello(&[0x11ec, 0x001d, 0x0017, 0x0018], &[0x11ec, 0x001d]);
        let flight = build::record(CONTENT_HANDSHAKE, &hello);
        let out = items(&flight, 3).unwrap();
        let [Item::Handshake { kind, body }] = &out[..] else {
            panic!("{out:?}")
        };
        assert_eq!(*kind, HANDSHAKE_CLIENT_HELLO);
        assert_eq!(
            client_hello(body).unwrap(),
            ClientHelloSummary {
                supported_groups: vec![
                    NamedGroup::X25519MLKEM768,
                    NamedGroup::X25519,
                    NamedGroup::secp256r1,
                    NamedGroup::secp384r1,
                ],
                key_shares: vec![NamedGroup::X25519MLKEM768, NamedGroup::X25519],
            }
        );
    }

    #[test]
    fn an_alert_is_reported_with_its_description() {
        let flight = build::record(CONTENT_ALERT, &[2, 40]);
        assert_eq!(
            items(&flight, 1).unwrap(),
            [Item::Alert { description: 40 }]
        );
    }

    #[test]
    fn bytes_that_are_not_tls_are_refused_by_name() {
        let err = items(b"HTTP/1.1 400 Bad Request\r\n", 64).unwrap_err();
        assert!(err.contains("not a TLS record"), "{err}");
        let mut huge = vec![CONTENT_HANDSHAKE, 3, 3];
        huge.extend_from_slice(&u16::MAX.to_be_bytes());
        let err = items(&huge, 64).unwrap_err();
        assert!(err.contains("over the"), "{err}");
    }

    /// Every truncation of a valid hello is an error, never a panic and
    /// never a wrong answer.
    #[test]
    fn a_truncated_hello_is_malformed_not_a_panic() {
        let server = build::server_hello(0x11ec, false);
        let server_body = &server[4..];
        for end in 0..server_body.len() {
            if let Ok(hello) = server_hello(&server_body[..end]) {
                // A cut exactly at the end of the fixed part leaves a valid
                // hello with no extensions.
                assert_eq!(hello.key_share, None, "cut at {end}");
            }
        }
        let client = build::client_hello(&[0x11ec], &[0x11ec]);
        let client_body = &client[4..];
        for end in 0..client_body.len() {
            if let Ok(groups) = client_hello(&client_body[..end]) {
                assert!(groups.supported_groups.is_empty(), "cut at {end}");
            }
        }
    }

    /// Arbitrary bytes, fed in arbitrary pieces, never panic the reader or
    /// the parsers.
    #[test]
    fn arbitrary_bytes_never_panic() {
        let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        // Handshake messages the reader handed to the parsers.
        let mut reached = 0usize;
        for _ in 0..2000 {
            let len = (next() % 600) as usize;
            let mut bytes: Vec<u8> = (0..len).map(|_| next() as u8).collect();
            // The parsers on the raw bytes, as a message body a peer chose.
            let _ = server_hello(&bytes);
            let _ = client_hello(&bytes);
            let _ = server_key_exchange_group(ECDHE_SUITE, &bytes);
            // Half the time, one well-formed record holding one complete
            // handshake message of a type the sniffer parses, with a random
            // body, so the reader passes the parsers something to read.
            if next() % 2 == 0 && bytes.len() > 9 {
                let kinds = [
                    HANDSHAKE_CLIENT_HELLO,
                    HANDSHAKE_SERVER_HELLO,
                    HANDSHAKE_SERVER_KEY_EXCHANGE,
                ];
                let kind = kinds[(next() % 3) as usize];
                let record = (bytes.len() - RECORD_HEADER) as u16;
                let message = (bytes.len() - RECORD_HEADER - 4) as u32;
                bytes[..3].copy_from_slice(&[CONTENT_HANDSHAKE, 3, 3]);
                bytes[3..5].copy_from_slice(&record.to_be_bytes());
                bytes[5] = kind;
                bytes[6..9].copy_from_slice(&message.to_be_bytes()[1..]);
            }
            let chunk = 1 + (next() % 50) as usize;
            if let Ok(out) = items(&bytes, chunk) {
                for item in out {
                    if let Item::Handshake { body, .. } = item {
                        reached += 1;
                        let _ = server_hello(&body);
                        let _ = client_hello(&body);
                        let _ = server_key_exchange_group(ECDHE_SUITE, &body);
                    }
                }
            }
        }
        // About half the rounds build a complete message; if the reader
        // stopped handing them over, this test would stop testing the
        // parsers without failing.
        assert!(
            reached > 500,
            "only {reached} handshake messages reached the parsers in 2000 rounds"
        );
    }

    const ECDHE_SUITE: CipherSuite = CipherSuite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256;

    /// A resumed TLS 1.2 session: ServerHello, ChangeCipherSpec, then a
    /// Finished that is encrypted although its record type is handshake.
    /// Whatever its bytes, it is reported as encrypted, never parsed. The
    /// garbage here would otherwise read as an oversized message.
    #[test]
    fn after_a_tls12_change_cipher_spec_every_record_is_encrypted() {
        let mut flight = build::record(CONTENT_HANDSHAKE, &build::tls12_server_hello(0xc02f));
        flight.extend_from_slice(&build::record(CONTENT_CHANGE_CIPHER_SPEC, &[1]));
        flight.extend_from_slice(&build::record(CONTENT_HANDSHAKE, &[0xff; 40]));
        flight.extend_from_slice(&build::record(CONTENT_ALERT, &[0xee; 26]));
        for chunk in [1, 7, flight.len()] {
            let out = items(&flight, chunk).expect("an encrypted Finished is not an error");
            assert_eq!(out.len(), 4, "{out:?}");
            assert!(matches!(
                out[0],
                Item::Handshake {
                    kind: HANDSHAKE_SERVER_HELLO,
                    ..
                }
            ));
            assert_eq!(
                out[1..],
                [Item::ChangeCipherSpec, Item::Encrypted, Item::Encrypted],
                "chunks of {chunk}"
            );
        }
    }

    #[test]
    fn a_tls12_ecdhe_server_key_exchange_names_its_curve() {
        assert_eq!(
            server_key_exchange_group(ECDHE_SUITE, &[3, 0x00, 0x1d, 32, 1, 2]),
            Some(NamedGroup::X25519)
        );
        assert_eq!(
            server_key_exchange_group(
                CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
                &[3, 0x00, 0x17, 65, 4]
            ),
            Some(NamedGroup::secp256r1)
        );
        assert_eq!(
            server_key_exchange_group(ECDHE_SUITE, &[1, 0, 0]),
            None,
            "not a named curve"
        );
        assert_eq!(
            server_key_exchange_group(ECDHE_SUITE, &[3, 0]),
            None,
            "truncated"
        );
    }

    /// A DHE ServerKeyExchange whose 768-byte prime (FFDHE6144) begins
    /// `0x03 0x00` is not read as a named curve: the suite says DHE.
    #[test]
    fn a_dhe_server_key_exchange_is_not_read_as_a_curve() {
        let mut body = vec![0x03, 0x00];
        body.extend_from_slice(&[0xff; 768]);
        assert_eq!(
            server_key_exchange_group(CipherSuite::TLS_DHE_RSA_WITH_AES_128_GCM_SHA256, &body),
            None
        );
        assert_eq!(
            server_key_exchange_group(CipherSuite::TLS_ECDHE_PSK_WITH_AES_128_CBC_SHA256, &body),
            None,
            "ECDHE_PSK puts an identity hint first"
        );
        assert_eq!(
            server_key_exchange_group(CipherSuite::Unknown(0xfefe), &body),
            None
        );
    }
}
