//! The TLS settings VTOP's endpoints and clients share.
//!
//! - [`crypto_provider`]: the rustls provider every first-party TLS endpoint
//!   is built with (aws-lc-rs, with the key-exchange order in [`kx_groups`]).
//!   The cluster planes (`vtop_meta::transport::tls::crypto_provider`) and
//!   the `/metrics` and OTLP endpoints (`vtop_observe::tls::crypto_provider`)
//!   re-export it. Before this crate each of those two crates had its own
//!   copy, with a test in `vtop-node` that the copies agreed.
//! - [`GroupName`] and [`TlsVersion`]: what a handshake negotiated, as
//!   bounded metric labels.
//! - [`metrics`]: the `vtop_tls_*` counters.
//! - [`observed_provider`]: a provider that counts the key exchanges a client
//!   completes, for a client whose TLS state VTOP cannot read but whose
//!   provider it can choose (the S3 upload client).
//! - `testkit` (feature `testkit`): a TLS server that records what each
//!   handshake negotiated, and a proxy that reads the negotiated group off
//!   the wire. Tests use them for clients whose TLS state VTOP cannot read
//!   (the AWS SDK, sqlx, librdkafka).

use std::sync::Arc;

use rustls::crypto::{CryptoProvider, SupportedKxGroup};

pub mod metrics;
mod names;
pub mod observe;

pub use names::{GroupName, TlsVersion};
pub use observe::observed_provider;

#[cfg(any(test, feature = "testkit"))]
pub mod testkit;

/// Which key-exchange groups a provider offers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KxPolicy {
    /// The hybrid post-quantum group X25519MLKEM768 first, then classical
    /// groups, so a peer without the hybrid group still completes the
    /// handshake.
    Offer,
    /// X25519MLKEM768 only: a peer without it fails the handshake. The
    /// hybrid group exists only in TLS 1.3, so a config built with this
    /// provider should allow TLS 1.3 only. A TLS 1.2 handshake with it fails
    /// for want of a group.
    Require,
}

/// rustls's aws-lc-rs provider with the [`KxPolicy::Offer`] key-exchange
/// order. Pass it to each config explicitly. Never install it as the process
/// default: it would change what third-party callers that leave the provider
/// implicit get (sqlx's `sslmode=verify-ca` verifier is one), and a crate that
/// turns rustls's `ring` feature on again would make the implicit choice
/// ambiguous.
pub fn crypto_provider() -> Arc<CryptoProvider> {
    crypto_provider_for(KxPolicy::Offer)
}

/// rustls's aws-lc-rs provider with the key-exchange groups of `policy`.
/// Everything else (cipher suites, signature algorithms, randomness) is
/// rustls's aws-lc-rs default.
pub fn crypto_provider_for(policy: KxPolicy) -> Arc<CryptoProvider> {
    Arc::new(CryptoProvider {
        kx_groups: kx_groups(policy),
        ..rustls::crypto::aws_lc_rs::default_provider()
    })
}

/// Key-exchange groups, most preferred first.
///
/// The order is set here rather than taken from rustls, because rustls's own
/// default moves with crate features and versions. On 0.23.46 the hybrid
/// group came first only when some crate in the build turned on
/// `prefer-post-quantum` (the AWS SDK did, so `vtop-node` built on its own
/// would have offered it last), and 0.23.48 moves P-384 ahead of X25519.
///
/// Under [`KxPolicy::Offer`], X25519 comes second. That also makes rustls
/// send an X25519 key share beside the hybrid one, so a peer without
/// X25519MLKEM768 (a release on ring, for one) completes on X25519
/// without a HelloRetryRequest. P-256 follows, as the group every TLS 1.3
/// peer must implement (RFC 8446 section 9.1).
///
/// P-384 is not offered. Since 0.23.49 a rustls server no longer takes the
/// client's first common group: it ranks P-384 above X25519 and P-256
/// whatever either side's order. With P-384 in this list, a v0.11.2 peer
/// (ring: X25519, P-256, P-384, one X25519 share) calling a server built
/// here would be sent a HelloRetryRequest and settle on P-384. Without it,
/// the groups such a peer shares with us rank equally and its first one,
/// X25519, is taken from the ClientHello.
pub fn kx_groups(policy: KxPolicy) -> Vec<&'static dyn SupportedKxGroup> {
    use rustls::crypto::aws_lc_rs::kx_group::{SECP256R1, X25519, X25519MLKEM768};
    match policy {
        KxPolicy::Offer => vec![X25519MLKEM768, X25519, SECP256R1],
        KxPolicy::Require => vec![X25519MLKEM768],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::{CipherSuite, NamedGroup, SignatureScheme};

    fn group_names(provider: &CryptoProvider) -> Vec<NamedGroup> {
        provider.kx_groups.iter().map(|g| g.name()).collect()
    }

    fn suites(provider: &CryptoProvider) -> Vec<CipherSuite> {
        provider.cipher_suites.iter().map(|s| s.suite()).collect()
    }

    fn signature_schemes(provider: &CryptoProvider) -> Vec<SignatureScheme> {
        provider
            .signature_verification_algorithms
            .supported_schemes()
    }

    /// What docs/SECURITY_MODEL.md says the cluster planes and the OTLP
    /// client offer, in order. The same list the tests in vtop-meta and
    /// vtop-observe pin through their re-exports.
    #[test]
    fn the_offered_groups_are_the_hybrid_group_then_x25519_and_p256() {
        assert_eq!(
            group_names(&crypto_provider()),
            [
                NamedGroup::X25519MLKEM768,
                NamedGroup::X25519,
                NamedGroup::secp256r1,
            ],
            "key-exchange groups in preference order"
        );
        assert_eq!(
            group_names(&crypto_provider_for(KxPolicy::Offer)),
            group_names(&crypto_provider()),
            "crypto_provider() is the Offer policy"
        );
    }

    #[test]
    fn require_offers_the_hybrid_group_and_nothing_else() {
        assert_eq!(
            group_names(&crypto_provider_for(KxPolicy::Require)),
            [NamedGroup::X25519MLKEM768]
        );
    }

    /// Only the key-exchange groups differ from rustls's aws-lc-rs default:
    /// the same cipher suites in the same order, the same signature
    /// algorithms, and not the FIPS module. This is the behaviour the two
    /// helpers this crate replaced had (`CryptoProvider { kx_groups, ..
    /// default_provider() }`), so moving them here changed nothing else.
    #[test]
    fn everything_but_the_groups_is_the_aws_lc_rs_default() {
        let default = rustls::crypto::aws_lc_rs::default_provider();
        for policy in [KxPolicy::Offer, KxPolicy::Require] {
            let provider = crypto_provider_for(policy);
            assert_eq!(
                suites(&provider),
                suites(&default),
                "{policy:?}: cipher suites"
            );
            assert_eq!(
                signature_schemes(&provider),
                signature_schemes(&default),
                "{policy:?}: signature verification algorithms"
            );
            assert!(
                !provider.fips(),
                "{policy:?}: the default aws-lc-rs build is not the FIPS module"
            );
        }
        let tls13: Vec<CipherSuite> = crypto_provider()
            .cipher_suites
            .iter()
            .filter(|suite| suite.version().version == rustls::ProtocolVersion::TLSv1_3)
            .map(|suite| suite.suite())
            .collect();
        assert_eq!(
            tls13,
            [
                CipherSuite::TLS13_AES_256_GCM_SHA384,
                CipherSuite::TLS13_AES_128_GCM_SHA256,
                CipherSuite::TLS13_CHACHA20_POLY1305_SHA256,
            ],
            "TLS 1.3 cipher suites in preference order"
        );
    }

    /// Every group the provider offers has a label of its own, so a metric
    /// never reports a group VTOP offered as `other`.
    #[test]
    fn every_offered_group_has_its_own_label() {
        for group in crypto_provider().kx_groups.iter() {
            assert_ne!(
                GroupName::from(group.name()),
                GroupName::Other,
                "{:?} is offered but has no label",
                group.name()
            );
        }
    }
}
