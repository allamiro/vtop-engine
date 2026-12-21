//! mTLS material and certificate identity for the metadata control plane.
//!
//! Peer identity is the leaf certificate's Common Name parsed as a decimal
//! [`MetaNodeId`]. Mutual TLS (TLS 1.3 only) authenticates the chain; the CN
//! mapping is an additional application-level binding so a valid cert for the
//! wrong node id is rejected.
//!
//! # Honest limitations
//!
//! - Identity is CN-only in this slice (no SAN URI / SPIFFE). Operators must
//!   issue peer certs with `CN=<meta-node-id>`.
//! - The crypto provider is named explicitly ([`crypto_provider`], aws-lc-rs)
//!   because workspace feature unification can compile in more than one
//!   rustls backend (ring comes with the opt-in Postgres client), and rustls
//!   then cannot choose one implicitly.

use super::wire::{TransportError, TransportResult};
use crate::keys::MetaNodeId;
use rustls::crypto::{CryptoProvider, SupportedKxGroup};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use std::path::Path;
use std::sync::Arc;
use tokio_rustls::{TlsAcceptor, TlsConnector};
use x509_parser::prelude::*;

/// TLS identity material for a meta node (peer or admin endpoint).
pub struct TlsMaterial {
    pub certificate_chain: Vec<CertificateDer<'static>>,
    pub private_key: PrivateKeyDer<'static>,
    pub trust_roots: RootCertStore,
}

impl TlsMaterial {
    /// Load PEM-encoded chain, key, and CA roots from disk.
    pub fn from_pem_files(
        cert_path: impl AsRef<Path>,
        key_path: impl AsRef<Path>,
        ca_path: impl AsRef<Path>,
    ) -> TransportResult<Self> {
        let certificate_chain = load_certs(cert_path.as_ref())?;
        let private_key = load_private_key(key_path.as_ref())?;
        let mut trust_roots = RootCertStore::empty();
        for cert in load_certs(ca_path.as_ref())? {
            trust_roots
                .add(cert)
                .map_err(|error| TransportError::Tls(format!("add CA: {error}")))?;
        }
        Ok(Self {
            certificate_chain,
            private_key,
            trust_roots,
        })
    }
}

fn load_certs(path: &Path) -> TransportResult<Vec<CertificateDer<'static>>> {
    let certs: Result<Vec<_>, _> = CertificateDer::pem_file_iter(path)
        .map_err(|error| TransportError::Tls(format!("open certs {}: {error}", path.display())))?
        .collect();
    let certs = certs
        .map_err(|error| TransportError::Tls(format!("parse certs {}: {error}", path.display())))?;
    if certs.is_empty() {
        return Err(TransportError::Tls(format!(
            "no certificates in {}",
            path.display()
        )));
    }
    Ok(certs)
}

fn load_private_key(path: &Path) -> TransportResult<PrivateKeyDer<'static>> {
    PrivateKeyDer::from_pem_file(path)
        .map_err(|error| TransportError::Tls(format!("parse key {}: {error}", path.display())))
}

/// The crypto provider every first-party TLS endpoint in the cluster planes
/// is built with: rustls's aws-lc-rs provider with the key-exchange order
/// below. vtop-observe keeps its own copy (`tls::crypto_provider`) because it
/// does not depend on this crate; the two must stay the same.
///
/// The provider is passed to each config explicitly and never installed as
/// the process default: more than one rustls backend can be compiled in
/// (ring comes with the opt-in Postgres client), and a process default would
/// change what third-party callers get as well.
pub fn crypto_provider() -> Arc<CryptoProvider> {
    Arc::new(CryptoProvider {
        kx_groups: kx_groups(),
        ..rustls::crypto::aws_lc_rs::default_provider()
    })
}

/// Key-exchange groups, most preferred first. The order is set here rather
/// than taken from rustls because rustls's own default moves with crate
/// features and versions: on 0.23.46 the hybrid group is first only when
/// some crate in the build turns on `prefer-post-quantum` (the AWS SDK does,
/// so `vtop-node` built on its own would have offered it last), and 0.23.48
/// moves P-384 ahead of X25519. The hybrid group goes first; X25519 second,
/// which also makes rustls send an X25519 share beside the hybrid one, so a
/// peer without X25519MLKEM768 (a release on ring) completes the handshake
/// on X25519 without a HelloRetryRequest.
///
/// P-384 is not offered. Since 0.23.49 a rustls server no longer takes the
/// client's first common group: it ranks P-384 above X25519 and P-256
/// whatever either side's order. With P-384 in this list, a v0.11.2 peer
/// (ring: X25519, P-256, P-384, one X25519 share) calling a server built
/// here would be sent a HelloRetryRequest and settle on P-384. Without it,
/// the groups such a peer shares with us rank equally and its first one,
/// X25519, is taken from the ClientHello. P-256 stays as the group every
/// TLS 1.3 peer must implement (RFC 8446 section 9.1).
fn kx_groups() -> Vec<&'static dyn SupportedKxGroup> {
    use rustls::crypto::aws_lc_rs::kx_group::{SECP256R1, X25519, X25519MLKEM768};
    vec![X25519MLKEM768, X25519, SECP256R1]
}

/// Build a TLS 1.3 mTLS server acceptor.
pub fn build_server_acceptor(material: TlsMaterial) -> TransportResult<TlsAcceptor> {
    server_acceptor_with(material, crypto_provider())
}

fn server_acceptor_with(
    material: TlsMaterial,
    provider: Arc<CryptoProvider>,
) -> TransportResult<TlsAcceptor> {
    let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(material.trust_roots),
        Arc::clone(&provider),
    )
    .build()
    .map_err(|error| TransportError::Tls(format!("client verifier: {error}")))?;
    let config = ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|error| TransportError::Tls(error.to_string()))?
        .with_client_cert_verifier(verifier)
        .with_single_cert(material.certificate_chain, material.private_key)
        .map_err(|error| TransportError::Tls(error.to_string()))?;
    Ok(TlsAcceptor::from(Arc::new(config)))
}

/// Build a TLS 1.3 mTLS client connector.
pub fn build_client_connector(material: TlsMaterial) -> TransportResult<TlsConnector> {
    client_connector_with(material, crypto_provider())
}

fn client_connector_with(
    material: TlsMaterial,
    provider: Arc<CryptoProvider>,
) -> TransportResult<TlsConnector> {
    let config = ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|error| TransportError::Tls(error.to_string()))?
        .with_root_certificates(material.trust_roots)
        .with_client_auth_cert(material.certificate_chain, material.private_key)
        .map_err(|error| TransportError::Tls(error.to_string()))?;
    Ok(TlsConnector::from(Arc::new(config)))
}

/// Parse `ServerName` for rustls SNI / cert name checks.
pub fn server_name(name: &str) -> TransportResult<ServerName<'static>> {
    ServerName::try_from(name.to_owned())
        .map_err(|error| TransportError::Tls(format!("server name {name:?}: {error}")))
}

/// Extract a leaf certificate's Common Name verbatim.
///
/// The CA controls this value, which is what makes it usable as an identity: a
/// client cannot choose its own name without the CA issuing it one. Callers
/// interpret the string (see [`crate::transport::authz::AdminIdentity`]); this
/// function does not.
pub fn common_name_from_cert(der: &CertificateDer<'_>) -> TransportResult<String> {
    let (_, cert) = X509Certificate::from_der(der.as_ref())
        .map_err(|error| TransportError::Identity(format!("parse leaf cert: {error}")))?;
    let cn = cert
        .subject()
        .iter_common_name()
        .next()
        .ok_or_else(|| TransportError::Identity("leaf certificate has no Common Name".to_owned()))?
        .as_str()
        .map_err(|error| TransportError::Identity(format!("CN is not UTF-8: {error}")))?;
    Ok(cn.to_owned())
}

/// Extract [`MetaNodeId`] from a leaf certificate's Common Name.
///
/// The CN must parse as a decimal integer matching the Raft node id;
/// non-numeric CNs are rejected. Note that `u64::from_str` accepts padding and
/// a leading sign, so `"007"` and `"+7"` both denote node 7 — several CN
/// spellings map to one id. That is harmless because the CA, not the client,
/// chooses the CN, but anything else deriving identity from a CN must use this
/// same parse so the two never disagree about who a certificate is.
pub fn meta_node_id_from_cert(der: &CertificateDer<'_>) -> TransportResult<MetaNodeId> {
    let cn = common_name_from_cert(der)?;
    let id: u64 = cn.parse().map_err(|_| {
        TransportError::Identity(format!("certificate CN {cn:?} is not a decimal MetaNodeId"))
    })?;
    Ok(MetaNodeId(id))
}

/// Require that the peer leaf CN equals `expected`.
pub fn assert_peer_identity(
    peer_certs: Option<&[CertificateDer<'_>]>,
    expected: MetaNodeId,
) -> TransportResult<()> {
    let leaf = peer_certs
        .and_then(|certs| certs.first())
        .ok_or_else(|| TransportError::Identity("peer presented no certificate".to_owned()))?;
    let actual = meta_node_id_from_cert(leaf)?;
    if actual != expected {
        return Err(TransportError::Identity(format!(
            "peer certificate CN maps to node {actual}, expected {expected}"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcgen::{CertificateParams, DistinguishedName, DnType, KeyPair};
    use rustls::pki_types::PrivatePkcs8KeyDer;

    fn cert_for_cn(cn: &str) -> (CertificateDer<'static>, PrivateKeyDer<'static>) {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        params.distinguished_name = DistinguishedName::new();
        params.distinguished_name.push(DnType::CommonName, cn);
        let cert = params.self_signed(&key).unwrap();
        (
            cert.der().clone(),
            PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
        )
    }

    #[test]
    fn cn_decimal_maps_to_meta_node_id() {
        let (der, _) = cert_for_cn("42");
        assert_eq!(meta_node_id_from_cert(&der).unwrap(), MetaNodeId(42));
    }

    #[test]
    fn non_decimal_cn_is_rejected() {
        let (der, _) = cert_for_cn("meta-node");
        assert!(matches!(
            meta_node_id_from_cert(&der),
            Err(TransportError::Identity(_))
        ));
    }

    /// The provider the docs describe: the three TLS 1.3 suites, and the
    /// hybrid post-quantum group offered first with X25519 right behind it,
    /// then P-256 and no P-384 (see `kx_groups`). A rustls bump that changes
    /// its defaults must not change what the cluster planes offer without
    /// this test being edited.
    #[test]
    fn the_provider_offers_the_hybrid_group_first_and_the_tls13_suites() {
        use rustls::{CipherSuite, NamedGroup};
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

    /// Two nodes that trust each other's self-signed leaf.
    fn mutual_material() -> (TlsMaterial, TlsMaterial) {
        let (server_leaf, server_key) = cert_for_cn("1");
        let (client_leaf, client_key) = cert_for_cn("2");
        let mut server_roots = RootCertStore::empty();
        server_roots.add(client_leaf.clone()).unwrap();
        let mut client_roots = RootCertStore::empty();
        client_roots.add(server_leaf.clone()).unwrap();
        (
            TlsMaterial {
                certificate_chain: vec![server_leaf],
                private_key: server_key,
                trust_roots: server_roots,
            },
            TlsMaterial {
                certificate_chain: vec![client_leaf],
                private_key: client_key,
                trust_roots: client_roots,
            },
        )
    }

    /// What a v0.11.2 peer offers: the ring provider's classical groups on
    /// rustls 0.23.46, X25519, P-256, P-384, and no hybrid one. Built on
    /// aws-lc-rs here, which puts the same group ids on the wire. As a
    /// server it runs this tree's rustls, not 0.23.46: since 0.23.49 that
    /// ranks P-384 first, which a real v0.11.2 server does not, so the test
    /// of a current client against it holds only because the current client
    /// does not offer P-384.
    fn classical_only() -> Arc<CryptoProvider> {
        use rustls::crypto::aws_lc_rs::kx_group::{SECP256R1, SECP384R1, X25519};
        Arc::new(CryptoProvider {
            kx_groups: vec![X25519, SECP256R1, SECP384R1],
            ..rustls::crypto::aws_lc_rs::default_provider()
        })
    }

    /// One mutual-TLS handshake over loopback TCP; the group each side
    /// reports it negotiated, server first, and whether the client was sent
    /// a HelloRetryRequest on the way.
    async fn negotiated_groups(
        acceptor: TlsAcceptor,
        connector: TlsConnector,
    ) -> (
        (rustls::NamedGroup, rustls::NamedGroup),
        Option<rustls::HandshakeKind>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let stream = acceptor
                .accept(tcp)
                .await
                .expect("server side of the handshake");
            let (_, conn) = stream.get_ref();
            assert!(
                conn.peer_certificates()
                    .is_some_and(|certs| !certs.is_empty()),
                "the server saw no client certificate: the handshake was not mutual"
            );
            conn.negotiated_key_exchange_group()
                .expect("server reports no key-exchange group")
                .name()
        };
        let client = async move {
            let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
            let stream = connector
                .connect(server_name("localhost").unwrap(), tcp)
                .await
                .expect("client side of the handshake");
            let (_, conn) = stream.get_ref();
            let group = conn
                .negotiated_key_exchange_group()
                .expect("client reports no key-exchange group")
                .name();
            (group, conn.handshake_kind())
        };
        let (server, (client, kind)) =
            tokio::time::timeout(std::time::Duration::from_secs(10), async {
                tokio::join!(server, client)
            })
            .await
            .expect("handshake did not finish within 10 s");
        ((server, client), kind)
    }

    /// Two nodes on this release agree on the hybrid post-quantum group.
    #[tokio::test]
    async fn two_current_nodes_negotiate_x25519mlkem768() {
        let (server, client) = mutual_material();
        let groups = negotiated_groups(
            build_server_acceptor(server).unwrap(),
            build_client_connector(client).unwrap(),
        )
        .await;
        assert_eq!(
            groups,
            (
                (
                    rustls::NamedGroup::X25519MLKEM768,
                    rustls::NamedGroup::X25519MLKEM768
                ),
                Some(rustls::HandshakeKind::Full)
            ),
            "(server, client) negotiated groups, and the handshake kind"
        );
    }

    /// Rolling upgrade, new client to old server: the old side does not know
    /// the hybrid group and the handshake completes on X25519 from the
    /// share the client sent beside the hybrid one, with no
    /// HelloRetryRequest.
    #[tokio::test]
    async fn a_current_client_reaches_a_classical_only_server_on_x25519() {
        let (server, client) = mutual_material();
        let groups = negotiated_groups(
            server_acceptor_with(server, classical_only()).unwrap(),
            build_client_connector(client).unwrap(),
        )
        .await;
        assert_eq!(
            groups,
            (
                (rustls::NamedGroup::X25519, rustls::NamedGroup::X25519),
                Some(rustls::HandshakeKind::Full)
            ),
            "(server, client) negotiated groups, and the handshake kind"
        );
    }

    /// Rolling upgrade, old client to new server: the new side still accepts
    /// a ClientHello without the hybrid group and settles on X25519, the
    /// group the old client sent a share for, with no HelloRetryRequest
    /// (the upgrade notes promise this). The new server runs this tree's
    /// rustls, so a bump that changes how a server picks its group fails
    /// here, as 0.23.49 did while P-384 was offered.
    #[tokio::test]
    async fn a_classical_only_client_reaches_a_current_server_on_x25519() {
        let (server, client) = mutual_material();
        let groups = negotiated_groups(
            build_server_acceptor(server).unwrap(),
            client_connector_with(client, classical_only()).unwrap(),
        )
        .await;
        assert_eq!(
            groups,
            (
                (rustls::NamedGroup::X25519, rustls::NamedGroup::X25519),
                Some(rustls::HandshakeKind::Full)
            ),
            "(server, client) negotiated groups, and the handshake kind"
        );
    }

    /// One handshake over loopback: the SERVER's verdict, with its error.
    /// The client's own result is not the verdict, because under TLS 1.3 a
    /// client finishes its side before the server has judged its
    /// certificate; the client's stream is held until the server is done.
    async fn server_verdict(acceptor: TlsAcceptor, connector: TlsConnector) -> Result<(), String> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = async move {
            let (tcp, _) = listener.accept().await.unwrap();
            acceptor
                .accept(tcp)
                .await
                .map(|_| ())
                .map_err(|error| error.to_string())
        };
        let client = async move {
            let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
            connector
                .connect(server_name("localhost").unwrap(), tcp)
                .await
        };
        let (verdict, _client) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            tokio::join!(server, client)
        })
        .await
        .expect("the handshake did not finish within 10 s");
        verdict
    }

    /// Threat T1 (#730): the acceptor every metadata listener is built on
    /// (`PeerServer::new` and `AdminServer::new` both call
    /// `build_server_acceptor`) refuses, in the handshake, a client that
    /// presents no certificate and one whose certificate its trust roots did
    /// not issue, even under the Common Name of a trusted node. The trusted
    /// client is accepted by the same acceptor, so a refusal is the
    /// certificate and not a broken listener.
    #[tokio::test]
    async fn the_server_acceptor_refuses_no_client_certificate_and_one_from_another_ca() {
        let (server, client) = mutual_material();
        let server_leaf = server.certificate_chain[0].clone();
        let acceptor = build_server_acceptor(server).unwrap();
        let mut trusts_server = RootCertStore::empty();
        trusts_server.add(server_leaf).unwrap();

        let accepted =
            server_verdict(acceptor.clone(), build_client_connector(client).unwrap()).await;
        assert!(
            accepted.is_ok(),
            "the client whose certificate the server trusts must be accepted"
        );

        let bare = ClientConfig::builder_with_provider(crypto_provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(trusts_server.clone())
            .with_no_client_auth();
        let refused = server_verdict(acceptor.clone(), TlsConnector::from(Arc::new(bare))).await;
        // Refused for the reason named, not for any handshake failure:
        // rustls's `NoCertificatesPresented`.
        assert!(
            matches!(&refused, Err(error) if error.contains("peer sent no certificates")),
            "a client with no certificate must be refused for presenting none: {refused:?}"
        );

        // CN "2" is the trusted client's name; the key and issuer are not.
        let (stranger_leaf, stranger_key) = cert_for_cn("2");
        let stranger = TlsMaterial {
            certificate_chain: vec![stranger_leaf],
            private_key: stranger_key,
            trust_roots: trusts_server,
        };
        let refused = server_verdict(acceptor, build_client_connector(stranger).unwrap()).await;
        // rustls's `InvalidCertificate`: the chain does not lead to a root
        // the server trusts.
        assert!(
            matches!(&refused, Err(error) if error.contains("invalid peer certificate")),
            "a client certificate from a CA the server does not trust must be refused as an \
             invalid certificate: {refused:?}"
        );
    }

    #[test]
    fn assert_peer_identity_checks_expected_id() {
        let (der, _) = cert_for_cn("3");
        let chain = [der];
        assert_peer_identity(Some(&chain), MetaNodeId(3)).unwrap();
        assert!(assert_peer_identity(Some(&chain), MetaNodeId(9)).is_err());
        assert!(assert_peer_identity(None, MetaNodeId(3)).is_err());
    }
}
