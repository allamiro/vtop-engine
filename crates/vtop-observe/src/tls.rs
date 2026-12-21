//! The rustls crypto provider for this crate's TLS endpoints: the `/metrics`
//! acceptor and the OTLP client.
//!
//! The same provider as `vtop_meta::transport::tls::crypto_provider`, which
//! the cluster planes use. This crate does not depend on vtop-meta (it would
//! bring the consensus stack into every process for one function), so the
//! definition is repeated here; the two must stay the same. Each has a test
//! pinning it, and `vtop-node`, which depends on both crates, has a test
//! that the two offer the same groups and suites in the same order (review
//! of #975): editing one copy and its own test fails there.

use std::sync::Arc;

use rustls::crypto::{CryptoProvider, SupportedKxGroup};

/// rustls's aws-lc-rs provider with an explicit key-exchange order, passed
/// to each config and never installed as the process default (more than one
/// rustls backend can be compiled in; a process default would change what
/// third-party callers get too).
pub fn crypto_provider() -> Arc<CryptoProvider> {
    Arc::new(CryptoProvider {
        kx_groups: kx_groups(),
        ..rustls::crypto::aws_lc_rs::default_provider()
    })
}

/// Most preferred first: the hybrid post-quantum group, then X25519 (which
/// also makes rustls send an X25519 share beside the hybrid one, so a peer
/// without the hybrid group needs no HelloRetryRequest), then P-256. Set
/// here rather than taken from rustls, whose default order moves with crate
/// features (`prefer-post-quantum`) and versions (0.23.48 puts P-384 ahead
/// of X25519). P-384 is left out because a rustls 0.23.49 server ranks it
/// above X25519 whatever the client's order, which would send a classical
/// client a HelloRetryRequest; vtop-meta's copy explains this in full.
fn kx_groups() -> Vec<&'static dyn SupportedKxGroup> {
    use rustls::crypto::aws_lc_rs::kx_group::{SECP256R1, X25519, X25519MLKEM768};
    vec![X25519MLKEM768, X25519, SECP256R1]
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustls::{CipherSuite, NamedGroup};

    /// What the security model says the observability plane offers; the
    /// same list as vtop-meta's test of its copy.
    #[test]
    fn the_provider_offers_the_hybrid_group_first_and_the_tls13_suites() {
        let provider = crypto_provider();
        let groups: Vec<NamedGroup> = provider.kx_groups.iter().map(|g| g.name()).collect();
        assert_eq!(
            groups,
            [
                NamedGroup::X25519MLKEM768,
                NamedGroup::X25519,
                NamedGroup::secp256r1,
            ],
            "key-exchange groups in preference order"
        );
        let tls13: Vec<CipherSuite> = provider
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
        assert!(
            !provider.fips(),
            "the default aws-lc-rs build is not the FIPS module"
        );
    }
}
