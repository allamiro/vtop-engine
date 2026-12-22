//! The `vtop_tls_*` counters: what each TLS key exchange settled on, and each
//! connection refused because the peer could not do the post-quantum key
//! exchange a setting required.
//!
//! One set per process, created on first use. A binary registers it into
//! its registry with [`register`]. The registry's `vtop` prefix gives the
//! names on `/metrics`:
//!
//! - `vtop_tls_handshakes_total{peer, tls_version, group}`
//! - `vtop_tls_pq_refused_total{peer}`
//!
//! Every label is from a fixed set ([`Peer`], [`TlsVersion`],
//! [`GroupName`]). The host, region, endpoint and error never become labels:
//! they go in the log line beside a count.
//!
//! The families have no series until a connection records one.

use std::sync::OnceLock;

use prometheus::{IntCounterVec, Opts};
use vtop_surface::Registry;

/// The error [`register`] returns: prometheus's, re-exported so a caller can
/// match `Error::AlreadyReg` without depending on prometheus itself.
pub use prometheus::Error;

use crate::{GroupName, TlsVersion};

/// The counter of completed key exchanges, without the registry's prefix.
pub const HANDSHAKES_TOTAL: &str = "tls_handshakes_total";
/// The counter of post-quantum refusals, without the registry's prefix.
pub const PQ_REFUSED_TOTAL: &str = "tls_pq_refused_total";

/// Which connection a count is about, as the `peer` label.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Peer {
    /// The engine's S3 upload client.
    S3,
    /// A probe handshake against the Kafka bootstrap servers.
    KafkaProbe,
    /// A probe handshake against the PostgreSQL state store.
    PostgresProbe,
}

impl Peer {
    /// Every value, in label order.
    pub const ALL: [Peer; 3] = [Peer::S3, Peer::KafkaProbe, Peer::PostgresProbe];

    /// The label value.
    pub fn as_label(self) -> &'static str {
        match self {
            Peer::S3 => "s3",
            Peer::KafkaProbe => "kafka_probe",
            Peer::PostgresProbe => "postgres_probe",
        }
    }
}

/// The two counters.
#[derive(Clone)]
pub struct TlsStats {
    /// Completed key exchanges, by `peer`, `tls_version` and `group`. One is
    /// not yet a verified connection: [`crate::observe`] says what it means.
    pub handshakes: IntCounterVec,
    /// Connections refused because the peer did not negotiate the hybrid
    /// post-quantum group a setting required, by `peer`.
    pub pq_refused: IntCounterVec,
}

impl TlsStats {
    /// A new, unregistered set. A process uses [`stats`]; this is for a test
    /// that needs counters no other test touches.
    pub fn new() -> Self {
        let counter_vec = |name: &str, help: &str, labels: &[&str]| {
            IntCounterVec::new(Opts::new(name, help), labels).expect("a static counter definition")
        };
        TlsStats {
            handshakes: counter_vec(
                HANDSHAKES_TOTAL,
                "TLS key exchanges completed, by peer, TLS version and group. Under TLS 1.3 the server certificate is checked after this point",
                &["peer", "tls_version", "group"],
            ),
            pq_refused: counter_vec(
                PQ_REFUSED_TOTAL,
                "TLS connections refused because the peer did not negotiate the hybrid post-quantum group a setting required, by peer",
                &["peer"],
            ),
        }
    }

    /// Register both counters into `registry`.
    ///
    /// `AlreadyReg` is returned, not swallowed: prometheus reports it for any
    /// collector with the same name and labels, which may be a different set
    /// than this one, and counting into a set the registry does not serve
    /// would lose every count without a sign. A caller that can run twice
    /// against one registry registers once (`vtop_cli::metrics_server`
    /// does).
    pub fn register(&self, registry: &Registry) -> Result<(), Error> {
        for collector in [self.handshakes.clone(), self.pq_refused.clone()] {
            registry.register(Box::new(collector))?;
        }
        Ok(())
    }

    /// Count one completed key exchange.
    pub fn record_handshake(&self, peer: Peer, version: TlsVersion, group: GroupName) {
        self.handshakes
            .with_label_values(&[peer.as_label(), version.as_label(), group.as_label()])
            .inc();
    }

    /// Count one connection refused for want of the hybrid group.
    pub fn record_pq_refused(&self, peer: Peer) {
        self.pq_refused.with_label_values(&[peer.as_label()]).inc();
    }
}

impl Default for TlsStats {
    fn default() -> Self {
        Self::new()
    }
}

static STATS: OnceLock<TlsStats> = OnceLock::new();

/// The process's counters.
pub fn stats() -> &'static TlsStats {
    STATS.get_or_init(TlsStats::new)
}

/// Register the process's counters into `registry`; as
/// [`TlsStats::register`], a second registration is an error.
pub fn register(registry: &Registry) -> Result<(), Error> {
    stats().register(registry)
}

#[cfg(test)]
mod tests {
    use super::*;
    use prometheus::{Encoder, TextEncoder};

    fn registry() -> Registry {
        Registry::new_custom(Some("vtop".into()), None).unwrap()
    }

    fn encode(registry: &Registry) -> String {
        let mut buf = Vec::new();
        TextEncoder::new()
            .encode(&registry.gather(), &mut buf)
            .unwrap();
        String::from_utf8(buf).unwrap()
    }

    /// The names and labels docs/surface/metrics-engine.txt carries for
    /// these two families.
    #[test]
    fn the_families_have_their_names_types_and_labels() {
        let registry = registry();
        TlsStats::new().register(&registry).unwrap();
        let lines: Vec<String> = registry
            .families()
            .unwrap()
            .iter()
            .map(vtop_surface::Family::line)
            .collect();
        assert_eq!(
            lines,
            [
                "vtop_tls_handshakes_total counter group,peer,tls_version",
                "vtop_tls_pq_refused_total counter peer",
            ]
        );
    }

    /// Before anything is recorded the families carry no series, so a scrape
    /// does not claim a handshake that never happened.
    #[test]
    fn nothing_is_exported_until_a_connection_records() {
        let registry = registry();
        TlsStats::new().register(&registry).unwrap();
        let text = encode(&registry);
        assert!(
            !text.contains("vtop_tls_"),
            "an unused set must export no series:\n{text}"
        );
    }

    /// A recorded handshake and refusal appear under their labels, with the
    /// exact count.
    #[test]
    fn a_recorded_handshake_and_refusal_are_exported_with_their_labels() {
        let registry = registry();
        let stats = TlsStats::new();
        stats.register(&registry).unwrap();
        stats.record_handshake(Peer::S3, TlsVersion::Tls13, GroupName::X25519Mlkem768);
        stats.record_handshake(Peer::S3, TlsVersion::Tls13, GroupName::X25519Mlkem768);
        stats.record_handshake(Peer::PostgresProbe, TlsVersion::Tls13, GroupName::X25519);
        stats.record_pq_refused(Peer::KafkaProbe);
        let text = encode(&registry);
        let series = |name: &str, labels: &[&str]| -> Vec<String> {
            text.lines()
                .filter(|line| line.starts_with(&format!("{name}{{")))
                .filter(|line| labels.iter().all(|label| line.contains(label)))
                .map(str::to_owned)
                .collect()
        };
        let hybrid = series(
            "vtop_tls_handshakes_total",
            &[
                r#"peer="s3""#,
                r#"tls_version="tls13""#,
                r#"group="x25519mlkem768""#,
            ],
        );
        assert_eq!(hybrid.len(), 1, "{text}");
        assert!(hybrid[0].ends_with(" 2"), "{}", hybrid[0]);
        let classical = series(
            "vtop_tls_handshakes_total",
            &[r#"peer="postgres_probe""#, r#"group="x25519""#],
        );
        assert_eq!(classical.len(), 1, "{text}");
        assert!(classical[0].ends_with(" 1"), "{}", classical[0]);
        let refused = series("vtop_tls_pq_refused_total", &[r#"peer="kafka_probe""#]);
        assert_eq!(
            refused,
            [r#"vtop_tls_pq_refused_total{peer="kafka_probe"} 1"#]
        );
    }

    /// A second registration of the same set is refused, and the first
    /// one still serves.
    #[test]
    fn registering_twice_into_one_registry_is_refused() {
        let registry = registry();
        let stats = TlsStats::new();
        stats.register(&registry).unwrap();
        assert!(matches!(
            stats.register(&registry),
            Err(prometheus::Error::AlreadyReg)
        ));
        stats.record_pq_refused(Peer::S3);
        let text = encode(&registry);
        assert_eq!(
            text.matches("vtop_tls_pq_refused_total{").count(),
            1,
            "registered once, served once:\n{text}"
        );
    }

    /// A different collector already holding the name is not taken for
    /// this set: registering fails, so the counts this set would record are
    /// not silently left unserved.
    #[test]
    fn a_different_collector_under_the_same_name_is_an_error() {
        let registry = registry();
        let impostor = IntCounterVec::new(
            Opts::new(HANDSHAKES_TOTAL, "someone else's"),
            &["peer", "tls_version", "group"],
        )
        .unwrap();
        registry.register(Box::new(impostor)).unwrap();
        let stats = TlsStats::new();
        assert!(matches!(
            stats.register(&registry),
            Err(prometheus::Error::AlreadyReg)
        ));
    }

    #[test]
    fn peer_labels_are_distinct() {
        let labels: std::collections::BTreeSet<_> =
            Peer::ALL.iter().map(|p| p.as_label()).collect();
        assert_eq!(labels.len(), Peer::ALL.len());
    }
}
