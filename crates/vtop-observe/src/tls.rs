//! The rustls crypto provider for this crate's TLS endpoints: the `/metrics`
//! acceptor and the OTLP client.
//!
//! The same provider as `vtop_meta::transport::tls::crypto_provider`, which
//! the cluster planes use: both re-export `vtop_tls::crypto_provider`. This
//! crate used to repeat the definition, because it does not depend on
//! vtop-meta (that would bring the consensus stack into every process for
//! one function). The test below still pins what it offers, and `vtop-node`
//! still checks that the two re-exports agree.

/// rustls's aws-lc-rs provider with the hybrid post-quantum group first,
/// passed to each config and never installed as the process default (more
/// than one rustls backend can be compiled in; a process default would
/// change what third-party callers get too).
pub use vtop_tls::crypto_provider;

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
                NamedGroup::secp384r1,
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
