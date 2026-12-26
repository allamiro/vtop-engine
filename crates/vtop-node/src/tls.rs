//! PEM loading glue: one loader (vtop-meta's) feeding every TLS surface.
//!
//! `ReplicaTlsMaterial` / `ServerTlsMaterial` are in-memory DER structs with
//! no file loaders of their own; rather than duplicate PEM parsing, convert
//! from [`vtop_meta::TlsMaterial`], whose field types match exactly.
//!
//! What a plane of a node loads here is loaded once and then watched by
//! [`vtop_observe::renewal`], which takes a renewed certificate over.

use crate::config::TlsPaths;
use rustls::RootCertStore;
use std::path::Path;
use std::sync::Arc;
use vtop_broker::replication::ReplicaTlsMaterial;
use vtop_broker::ServerTlsMaterial;
use vtop_meta::TlsMaterial;
use vtop_observe::certificates::Plane;
use vtop_observe::renewal::{self, Files, Paths};

/// The TLS material for one plane of this node, as the process loaded it the
/// first time. What is built with it shows the certificate that was taken over
/// last.
pub fn meta_material(plane: Plane, paths: &TlsPaths) -> Result<TlsMaterial, String> {
    material(renewal::load(plane, &paths_of(paths), read)?)
}

fn material(files: Files) -> Result<TlsMaterial, String> {
    let mut trust_roots = RootCertStore::empty();
    for ca in files.ca {
        trust_roots
            .add(ca)
            .map_err(|error| format!("load TLS material: add CA: {error}"))?;
    }
    Ok(TlsMaterial {
        certificate_chain: files.chain,
        private_key: files.key,
        trust_roots,
    })
}

fn paths_of(paths: &TlsPaths) -> Paths {
    Paths {
        cert: paths.cert.clone(),
        key: paths.key.clone(),
        ca: Some(paths.ca.clone()),
    }
}

fn read(paths: &Paths) -> Result<Files, String> {
    check_private_key(&paths.key)?;
    let ca = paths.ca.as_ref().ok_or("no CA file")?;
    let (material, ca) = TlsMaterial::from_pem_files_with_ca(&paths.cert, &paths.key, ca)
        .map_err(|error| format!("load TLS material: {error}"))?;
    Ok(Files {
        chain: material.certificate_chain,
        key: material.private_key,
        ca,
    })
}

/// The files of the observability endpoint. Its key is checked like every
/// other (#732, S1).
pub fn read_observability(paths: &Paths) -> Result<Files, String> {
    check_private_key(&paths.key)?;
    renewal::from_pem_files(paths)
}

/// Refuse a TLS private key other local users can reach, before it is read
/// (#732, S1), by the rule the engine applies to its own secret files
/// (#733): writable by group or other is refused outright; readable by
/// group or other is refused unless the directory is closed to them or the
/// file is a read-only Kubernetes Secret mount (the chart's `0440` with
/// `fsGroup`). A node reads no engine config, so there is no override. The
/// message names the file, its mode and the `chmod` to run. Unix only.
pub fn check_private_key(path: &Path) -> Result<(), String> {
    use vtop_core::secret_file::{enforce, SecretFile, SecretFileKind, SecretPolicy};
    enforce(
        &SecretFile::new(SecretFileKind::TlsPrivateKey, "TLS private key", path),
        &SecretPolicy::strict(),
    )
    .map_err(|refusal| refusal.to_string())
}

pub fn replica_material(paths: &TlsPaths) -> Result<ReplicaTlsMaterial, String> {
    let material = meta_material(Plane::Replica, paths)?;
    Ok(ReplicaTlsMaterial {
        certificate_chain: material.certificate_chain,
        private_key: material.private_key,
        trust_roots: material.trust_roots,
    })
}

pub fn server_material(paths: &TlsPaths) -> Result<ServerTlsMaterial, String> {
    let material = meta_material(Plane::Native, paths)?;
    Ok(ServerTlsMaterial {
        certificate_chain: material.certificate_chain,
        private_key: material.private_key,
        client_roots: material.trust_roots,
    })
}

/// TLS 1.3 mTLS client config for the produce/fetch and replica planes, for
/// the commands that ask something and end.
pub fn client_config(paths: &TlsPaths) -> Result<Arc<rustls::ClientConfig>, String> {
    let material = material(read(&paths_of(paths))?)?;
    let config =
        rustls::ClientConfig::builder_with_provider(vtop_meta::transport::tls::crypto_provider())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|error| error.to_string())?
            .with_root_certificates(material.trust_roots)
            .with_client_auth_cert(material.certificate_chain, material.private_key)
            .map_err(|error| error.to_string())?;
    Ok(Arc::new(config))
}

/// The observability plane (`vtop-observe`) and the cluster planes
/// (`vtop-meta`) each export a `crypto_provider`. Both now re-export
/// `vtop_tls::crypto_provider`; until then each repeated the definition and
/// each crate's own test pinned only its own copy. This crate depends on
/// both, so it checks that they still offer the same thing (review of #975):
/// a crate that goes back to a copy of its own and edits it fails here.
#[cfg(test)]
mod provider_tests {
    use rustls::crypto::CryptoProvider;

    fn offered(provider: &CryptoProvider) -> (Vec<rustls::NamedGroup>, Vec<rustls::CipherSuite>) {
        (
            provider
                .kx_groups
                .iter()
                .map(|group| group.name())
                .collect(),
            provider
                .cipher_suites
                .iter()
                .map(|suite| suite.suite())
                .collect(),
        )
    }

    #[test]
    fn the_observability_and_cluster_planes_offer_the_same_tls() {
        let cluster = vtop_meta::transport::tls::crypto_provider();
        let observe = vtop_observe::tls::crypto_provider();
        assert_eq!(
            offered(&cluster),
            offered(&observe),
            "vtop-observe's provider and vtop-meta's must offer the same key-exchange \
             groups and cipher suites, in the same order"
        );
        assert_eq!(
            cluster.fips(),
            observe.fips(),
            "the two providers' FIPS mode"
        );
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    /// A key in a directory other users can enter, with `mode`. The content
    /// is not a key: a refusal must come before anything reads it.
    fn key_with_mode(dir: &tempfile::TempDir, mode: u32) -> TlsPaths {
        let open = dir.path().join("certs");
        std::fs::create_dir(&open).unwrap();
        std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o755)).unwrap();
        let key = open.join("node-key.pem");
        std::fs::write(&key, b"not a key").unwrap();
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(mode)).unwrap();
        TlsPaths {
            ca: open.join("ca.pem"),
            cert: open.join("node.pem"),
            key,
        }
    }

    /// #732 (S1): a node refuses a TLS private key other users can read,
    /// naming the file, its mode and the chmod, before reading it.
    #[test]
    fn a_tls_private_key_other_users_can_read_is_refused_before_it_is_read() {
        let dir = tempfile::tempdir().unwrap();
        let paths = key_with_mode(&dir, 0o644);
        let refused = meta_material(Plane::MetaPeer, &paths)
            .err()
            .expect("a 0644 key is refused");
        let path = paths.key.display().to_string();
        for needed in [
            format!("TLS private key: {path} has mode 0644"),
            "every other user on this host".to_owned(),
            format!("`chmod 0400 {path}`"),
            "the file was not read".to_owned(),
        ] {
            assert!(
                refused.contains(&needed),
                "{needed:?} missing from {refused}"
            );
        }
        assert!(
            !refused.contains("allow_loose_secret_permissions"),
            "a node has no engine config, so no override is offered: {refused}"
        );
        // The observability endpoint's key is held to the same rule.
        let refused = read_observability(&paths_of(&paths)).err().unwrap();
        assert!(refused.contains("has mode 0644"), "{refused}");
    }

    #[test]
    fn a_tls_private_key_other_users_can_write_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let paths = key_with_mode(&dir, 0o660);
        let refused = meta_material(Plane::MetaPeer, &paths)
            .err()
            .expect("a 0660 key is refused");
        assert!(
            refused.contains("has mode 0660") && refused.contains("`chmod go-w"),
            "{refused}"
        );
    }

    /// An owner-only key passes the check and is then read: the error is
    /// the PEM loader's, not a permission refusal.
    #[test]
    fn an_owner_only_tls_private_key_is_read() {
        let dir = tempfile::tempdir().unwrap();
        let paths = key_with_mode(&dir, 0o600);
        assert!(check_private_key(&paths.key).is_ok());
        let error = meta_material(Plane::MetaPeer, &paths)
            .err()
            .expect("the files are not PEM");
        assert!(error.starts_with("load TLS material"), "{error}");
    }
}
