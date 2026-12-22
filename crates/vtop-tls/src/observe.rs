//! Records what a client's key exchanges settle on, for a client that shows
//! VTOP no TLS state.
//!
//! The AWS SDK builds its own rustls `ClientConfig` and hides the connection,
//! so VTOP cannot ask it which group a store chose. It does accept a
//! `CryptoProvider`. [`observed_provider`] wraps each key-exchange group of
//! one: the wrapper hands every call to the group it wraps, and counts an
//! exchange that completes (`vtop_tls_handshakes_total`). What the client
//! offers, and in which order, does not change.
//!
//! What a count means:
//!
//! - It is a completed key exchange, not a verified connection. Under TLS 1.3
//!   the client completes the exchange on the ServerHello and checks the
//!   certificate after it, so a connection refused for its certificate has
//!   been counted. Under TLS 1.2 rustls checks the certificate first.
//! - One connection is one key exchange, however many requests it carries. A
//!   TLS 1.3 session resumption makes a new exchange and is counted. A TLS 1.2
//!   resumption makes none and is not.
//! - Only a client's exchanges are counted. A server calls
//!   `SupportedKxGroup::start_and_complete`, which forwards without a record.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::{Mutex, OnceLock, PoisonError};

use rustls::crypto::{
    ActiveKeyExchange, CompletedKeyExchange, CryptoProvider, SharedSecret, SupportedKxGroup,
};
use rustls::ffdhe_groups::FfdheGroup;
use rustls::{Error, NamedGroup, ProtocolVersion, SupportedProtocolVersion};

use crate::metrics::{self, Peer};
use crate::GroupName;

/// `base` with every key-exchange group wrapped so that a completed exchange
/// is counted for `peer`, and logged the first time the process sees its TLS
/// version and group. Everything else is `base`'s.
///
/// Give it a plain provider: wrapping one that is already observed would count
/// each exchange twice.
pub fn observed_provider(base: CryptoProvider, peer: Peer) -> CryptoProvider {
    let hybrid_offered = base
        .kx_groups
        .iter()
        .any(|group| group.name() == NamedGroup::X25519MLKEM768);
    let kx_groups = base
        .kx_groups
        .iter()
        .map(|&inner| observed_group(inner, peer, hybrid_offered))
        .collect();
    CryptoProvider { kx_groups, ..base }
}

/// What makes two wrappers the same one: the peer, the wrapped group (its
/// code point and its address, since two backends can each have an X25519),
/// and whether the hybrid group is offered beside it.
type WrapperKey = (Peer, u16, usize, bool);

/// Every wrapper made so far. rustls wants `&'static` groups, so a wrapper is
/// leaked; this keeps that to one per key, however many clients a process
/// builds.
fn wrappers() -> &'static Mutex<HashMap<WrapperKey, &'static ObservedKxGroup>> {
    static WRAPPERS: OnceLock<Mutex<HashMap<WrapperKey, &'static ObservedKxGroup>>> =
        OnceLock::new();
    WRAPPERS.get_or_init(Mutex::default)
}

fn observed_group(
    inner: &'static dyn SupportedKxGroup,
    peer: Peer,
    hybrid_offered: bool,
) -> &'static dyn SupportedKxGroup {
    let address = (inner as *const dyn SupportedKxGroup).cast::<()>() as usize;
    let key = (peer, u16::from(inner.name()), address, hybrid_offered);
    let mut wrappers = wrappers().lock().unwrap_or_else(PoisonError::into_inner);
    *wrappers.entry(key).or_insert_with(|| {
        Box::leak(Box::new(ObservedKxGroup {
            inner,
            observer: Observer {
                peer,
                hybrid_offered,
            },
        }))
    })
}

/// Whose exchanges a wrapper records.
#[derive(Clone, Copy)]
struct Observer {
    peer: Peer,
    /// Whether the client also offers X25519MLKEM768, so that a classical
    /// result is the server's choice.
    hybrid_offered: bool,
}

impl Observer {
    /// Count one completed exchange, and log it if the process has not seen
    /// this version and group for this peer before.
    fn record(self, version: ProtocolVersion, group: NamedGroup) {
        metrics::stats().record_handshake(self.peer, version.into(), group.into());
        if first_time(self.peer, version, group) {
            tracing::info!("{}", self.line(version, group));
        }
    }

    /// The log line. It names no host or endpoint: the wrapper does not know
    /// them.
    fn line(self, version: ProtocolVersion, group: NamedGroup) -> String {
        let client = match self.peer {
            Peer::S3 => "S3",
            Peer::KafkaProbe => "Kafka probe",
            Peer::PostgresProbe => "PostgreSQL probe",
        };
        let version = match version {
            ProtocolVersion::TLSv1_2 => "TLSv1.2".to_owned(),
            ProtocolVersion::TLSv1_3 => "TLSv1.3".to_owned(),
            other => format!("{other:?}"),
        };
        let choice = if self.hybrid_offered && !GroupName::from(group).is_post_quantum() {
            ": the endpoint did not choose the hybrid group"
        } else {
            ""
        };
        format!("{client} TLS negotiated tls={version} group={group:?}{choice}")
    }
}

/// The versions and groups already logged. A client completes an exchange
/// only on a group it offered, so this stays a handful of entries.
fn logged() -> &'static Mutex<HashSet<(Peer, u16, u16)>> {
    static LOGGED: OnceLock<Mutex<HashSet<(Peer, u16, u16)>>> = OnceLock::new();
    LOGGED.get_or_init(Mutex::default)
}

fn first_time(peer: Peer, version: ProtocolVersion, group: NamedGroup) -> bool {
    logged()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert((peer, u16::from(version), u16::from(group)))
}

/// A key-exchange group that records the exchanges completed on it.
struct ObservedKxGroup {
    inner: &'static dyn SupportedKxGroup,
    observer: Observer,
}

/// As the wrapped group prints, so rustls's own debug output is unchanged.
impl fmt::Debug for ObservedKxGroup {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.inner.fmt(f)
    }
}

impl SupportedKxGroup for ObservedKxGroup {
    fn start(&self) -> Result<Box<dyn ActiveKeyExchange>, Error> {
        Ok(Box::new(ObservedActive {
            inner: self.inner.start()?,
            observer: self.observer,
        }))
    }

    fn start_and_complete(&self, peer_pub_key: &[u8]) -> Result<CompletedKeyExchange, Error> {
        self.inner.start_and_complete(peer_pub_key)
    }

    fn ffdhe_group(&self) -> Option<FfdheGroup<'static>> {
        self.inner.ffdhe_group()
    }

    fn name(&self) -> NamedGroup {
        self.inner.name()
    }

    fn fips(&self) -> bool {
        self.inner.fips()
    }

    fn usable_for_version(&self, version: ProtocolVersion) -> bool {
        self.inner.usable_for_version(version)
    }
}

/// A started exchange that records itself when it completes. rustls 0.23.49
/// ends a client's exchange through one of three calls, so all three record:
/// `complete` (TLS 1.3, the group of the key share), `complete_hybrid_component`
/// (TLS 1.3, the classical half of a hybrid share) and
/// `complete_for_tls_version` (TLS 1.2).
struct ObservedActive {
    inner: Box<dyn ActiveKeyExchange>,
    observer: Observer,
}

impl ActiveKeyExchange for ObservedActive {
    fn complete(self: Box<Self>, peer_pub_key: &[u8]) -> Result<SharedSecret, Error> {
        let group = self.inner.group();
        let secret = self.inner.complete(peer_pub_key)?;
        self.observer.record(ProtocolVersion::TLSv1_3, group);
        Ok(secret)
    }

    fn complete_for_tls_version(
        self: Box<Self>,
        peer_pub_key: &[u8],
        tls_version: &SupportedProtocolVersion,
    ) -> Result<SharedSecret, Error> {
        let group = self.inner.group();
        // The wrapped exchange's method, not this one's `complete`, which
        // would record a second time.
        let secret = self
            .inner
            .complete_for_tls_version(peer_pub_key, tls_version)?;
        self.observer.record(tls_version.version, group);
        Ok(secret)
    }

    fn hybrid_component(&self) -> Option<(NamedGroup, &[u8])> {
        self.inner.hybrid_component()
    }

    fn complete_hybrid_component(
        self: Box<Self>,
        peer_pub_key: &[u8],
    ) -> Result<SharedSecret, Error> {
        // rustls calls this only when `hybrid_component` names a group.
        let component = self
            .inner
            .hybrid_component()
            .map_or_else(|| self.inner.group(), |(group, _)| group);
        let secret = self.inner.complete_hybrid_component(peer_pub_key)?;
        self.observer.record(ProtocolVersion::TLSv1_3, component);
        Ok(secret)
    }

    fn pub_key(&self) -> &[u8] {
        self.inner.pub_key()
    }

    fn ffdhe_group(&self) -> Option<FfdheGroup<'static>> {
        self.inner.ffdhe_group()
    }

    fn group(&self) -> NamedGroup {
        self.inner.group()
    }
}

#[cfg(test)]
mod tests;
