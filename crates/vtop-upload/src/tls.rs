//! The TLS side of the S3 client: the SDK's own HTTPS client, built with a
//! rustls provider VTOP names, so that each connection's TLS version and
//! key-exchange group are counted
//! (`vtop_tls_handshakes_total{peer="s3"}`, [`vtop_tls::observe`]).
//!
//! It changes nothing an endpoint can see. The key-exchange groups are
//! rustls's aws-lc-rs default, as in the SDK's client, and not VTOP's own
//! list (`vtop_tls::kx_groups`), which leaves P-384 out. The trust store,
//! the proxy variables, the timeouts, HTTP/2 and connection reuse stay with
//! the SDK's code.
//!
//! The SDK takes a caller's provider only in a build with `--cfg
//! aws_sdk_unstable`, which `.cargo/config.toml` sets for this workspace. A
//! `RUSTFLAGS` in the environment, or a `target.*.rustflags` in a user's own
//! cargo configuration, replaces that setting, and a build started outside
//! this repository does not read it. A build without the flag compiles and
//! uploads the same way, through the SDK's default client: it records nothing
//! and says so when the client is built.
//!
//! Only the S3 client is covered. The SDK's credential providers (STS, SSO,
//! web identity) make their own connections with the SDK's default client.

/// Whether this build's S3 client is built with VTOP's provider, and so
/// records what it negotiates.
pub const EXPLICIT_S3_TLS: bool = cfg!(vtop_s3_explicit_tls);

/// What the S3 client asks of a connection's key exchange.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum S3TlsMode {
    /// Offer the hybrid post-quantum group first and accept a classical one.
    Offer,
}

/// Give `builder` the HTTPS client for `mode`, and log which client that is.
/// In a build without the flag, `builder` comes back as it was.
#[cfg(vtop_s3_explicit_tls)]
pub fn install(
    builder: aws_sdk_s3::config::Builder,
    mode: S3TlsMode,
) -> aws_sdk_s3::config::Builder {
    explicit::install(builder, mode)
}

/// Give `builder` the HTTPS client for `mode`, and log which client that is.
/// In a build without the flag, `builder` comes back as it was.
#[cfg(not(vtop_s3_explicit_tls))]
pub fn install(
    builder: aws_sdk_s3::config::Builder,
    mode: S3TlsMode,
) -> aws_sdk_s3::config::Builder {
    match mode {
        S3TlsMode::Offer => tracing::warn!(
            "S3 TLS: this build uses the SDK default client (built without --cfg \
             aws_sdk_unstable). Uploads work as usual, but the negotiated key-exchange group is \
             not recorded: vtop_tls_handshakes_total has no peer=\"s3\" series. To record it, \
             add --cfg aws_sdk_unstable to the flags of the build: docs/install/from-source.md"
        ),
    }
    builder
}

#[cfg(vtop_s3_explicit_tls)]
mod explicit {
    use aws_smithy_http_client::proxy::ProxyConfig;
    use aws_smithy_http_client::tls::{self, rustls_provider::CryptoMode};
    use aws_smithy_http_client::{Builder, ConnectorBuilder};
    use rustls::crypto::CryptoProvider;
    use rustls::{CipherSuite, ProtocolVersion};
    use vtop_tls::metrics::Peer;

    use super::S3TlsMode;

    /// The cipher suites the SDK leaves its built-in providers, in its order.
    /// It leaves a caller's provider as it is, so the same list is applied
    /// here. Copy of aws-smithy-http-client 1.1.13
    /// `client/tls/rustls_provider.rs::restrict_ciphers`; compare again on
    /// every SDK bump.
    const CIPHER_SUITES: [CipherSuite; 7] = [
        CipherSuite::TLS13_AES_256_GCM_SHA384,
        CipherSuite::TLS13_AES_128_GCM_SHA256,
        CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384,
        CipherSuite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
        CipherSuite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384,
        CipherSuite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256,
        CipherSuite::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256,
    ];

    fn restrict_ciphers(base: CryptoProvider) -> CryptoProvider {
        let cipher_suites = CIPHER_SUITES
            .iter()
            .filter_map(|wanted| {
                base.cipher_suites
                    .iter()
                    .find(|suite| suite.suite() == *wanted)
                    .copied()
            })
            .collect();
        CryptoProvider {
            cipher_suites,
            ..base
        }
    }

    fn provider(mode: S3TlsMode) -> CryptoProvider {
        let base = match mode {
            S3TlsMode::Offer => rustls::crypto::aws_lc_rs::default_provider(),
        };
        vtop_tls::observed_provider(restrict_ciphers(base), Peer::S3)
    }

    pub(super) fn install(
        builder: aws_sdk_s3::config::Builder,
        mode: S3TlsMode,
    ) -> aws_sdk_s3::config::Builder {
        let provider = provider(mode);
        log_client(&provider);
        // Copy of aws-smithy-runtime 1.11.3
        // `client/http.rs::default_https_client`, with VTOP's provider for the
        // SDK's; compare again on every SDK bump. Not the SDK's
        // `Builder::build_https`: that one never sets a proxy, so
        // `HTTPS_PROXY` would stop working.
        let client = Builder::new().build_with_connector_fn(move |settings, components| {
            let mut connector = ConnectorBuilder::default()
                .tls_provider(tls::Provider::Rustls(CryptoMode::Custom(provider.clone())));
            connector.set_connector_settings(settings.cloned());
            if let Some(components) = components {
                connector.set_sleep_impl(components.sleep_impl());
            }
            connector.set_proxy_config(Some(ProxyConfig::from_env()));
            connector.build()
        });
        builder.http_client(client)
    }

    /// `provider=explicit(aws-lc-rs)` is also how the release and the image
    /// checks tell, from a binary, that it was built with the flag. Only this
    /// branch holds it: keep the text out of the other one.
    fn log_client(provider: &CryptoProvider) {
        let groups: Vec<String> = provider
            .kx_groups
            .iter()
            .map(|group| format!("{:?}", group.name()))
            .collect();
        // What the SDK's connector allows: rustls's safe defaults.
        let mut versions: Vec<&str> = rustls::DEFAULT_VERSIONS
            .iter()
            .map(|supported| match supported.version {
                ProtocolVersion::TLSv1_2 => "1.2",
                ProtocolVersion::TLSv1_3 => "1.3",
                _ => "other",
            })
            .collect();
        versions.sort_unstable();
        tracing::info!(
            "S3 TLS: provider=explicit(aws-lc-rs) groups=[{}] ciphers={} versions={} \
             roots=system proxy=env record_group=true require_post_quantum=false",
            groups.join(", "),
            provider.cipher_suites.len(),
            versions.join("+"),
        );
    }
}
