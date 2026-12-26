//! The certificate a process shows, which can change while it runs (#727).
//!
//! Every endpoint of the cluster planes takes the certificate it shows from
//! here, at each new handshake. [`renewable`] registers one that may change;
//! [`shown`] gives it to every endpoint that is built with the same certificate
//! and key, also to one that is built later. A certificate nobody registered
//! never changes.
//!
//! Only the certificate and its key change. What an endpoint accepts others by,
//! its key exchange and the TLS sessions it remembers stay as they were built.
//! Whether a certificate may take the place of another is not decided here: see
//! `vtop_observe::renewal`.

use rustls::client::ResolvesClientCert;
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::{ClientHello, ResolvesServerCert};
use rustls::sign::CertifiedKey;
use rustls::{Error, SignatureScheme};
use std::fmt;
use std::sync::{Arc, Mutex, PoisonError, RwLock};

/// A certificate as a TLS endpoint shows it now.
pub struct Shown {
    /// What it was made with, by which [`shown`] finds it.
    first: (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>),
    now: RwLock<Arc<CertifiedKey>>,
}

static RENEWABLE: Mutex<Vec<Arc<Shown>>> = Mutex::new(Vec::new());

impl Shown {
    fn new(
        chain: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
        provider: &CryptoProvider,
    ) -> Result<Self, Error> {
        let now = CertifiedKey::from_der(chain.clone(), key.clone_key(), provider)?;
        Ok(Self {
            first: (chain, key),
            now: RwLock::new(Arc::new(now)),
        })
    }

    fn now(&self) -> Arc<CertifiedKey> {
        Arc::clone(&self.now.read().unwrap_or_else(PoisonError::into_inner))
    }

    /// The certificate, with its chain.
    pub fn chain(&self) -> Vec<CertificateDer<'static>> {
        self.now().cert.clone()
    }

    /// Show `renewed` from the next handshake on. Open connections go on.
    pub fn renew(&self, renewed: CertifiedKey) {
        *self.now.write().unwrap_or_else(PoisonError::into_inner) = Arc::new(renewed);
    }
}

// Not the key.
impl fmt::Debug for Shown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shown").finish_non_exhaustive()
    }
}

impl ResolvesServerCert for Shown {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.now())
    }
}

impl ResolvesClientCert for Shown {
    fn resolve(&self, _: &[&[u8]], _: &[SignatureScheme]) -> Option<Arc<CertifiedKey>> {
        Some(self.now())
    }

    fn has_certs(&self) -> bool {
        true
    }
}

/// `chain` with its `key`, for an endpoint. An error if they do not belong
/// together.
pub fn shown(
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
    provider: &CryptoProvider,
) -> Result<Arc<Shown>, Error> {
    let same = |known: &&Arc<Shown>| known.first.0 == chain && known.first.1 == key;
    let renewable = RENEWABLE.lock().unwrap_or_else(PoisonError::into_inner);
    let known = renewable.iter().find(same).cloned();
    drop(renewable);
    match known {
        Some(known) => Ok(known),
        None => Shown::new(chain, key, provider).map(Arc::new),
    }
}

/// [`shown`], and from now on every endpoint built with this `chain` and `key`
/// gets the same one, for the life of the process.
pub fn renewable(
    chain: Vec<CertificateDer<'static>>,
    key: PrivateKeyDer<'static>,
    provider: &CryptoProvider,
) -> Result<Arc<Shown>, Error> {
    let found = shown(chain, key, provider)?;
    let mut renewable = RENEWABLE.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(known) = renewable.iter().find(|known| known.first == found.first) {
        return Ok(Arc::clone(known));
    }
    renewable.push(Arc::clone(&found));
    Ok(found)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn certificate() -> (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>) {
        let made = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
        let key = PrivateKeyDer::Pkcs8(made.signing_key.serialize_der().into());
        (vec![made.cert.der().clone()], key)
    }

    #[test]
    fn a_registered_certificate_changes_for_everybody_who_shows_it() {
        let provider = crate::crypto_provider();
        let ((old, key), (new, new_key)) = (certificate(), certificate());
        let get = || shown(old.clone(), key.clone_key(), &provider).unwrap();
        let alone = get();
        let registered = renewable(old.clone(), key.clone_key(), &provider).unwrap();
        let again = renewable(old.clone(), key.clone_key(), &provider).unwrap();
        assert!(Arc::ptr_eq(&registered, &again));
        let before = get();
        registered.renew(CertifiedKey::from_der(new.clone(), new_key, &provider).unwrap());
        // The one from before it was registered is nobody's to renew.
        assert_eq!(alone.chain(), old);
        assert_eq!(before.chain(), new);
        // A metadata node builds a new client for every message, from the
        // certificate it was started with.
        assert_eq!(get().chain(), new);
    }

    #[test]
    fn a_key_of_another_certificate_is_refused() {
        let provider = crate::crypto_provider();
        let ((chain, _), (_, key)) = (certificate(), certificate());
        shown(chain, key, &provider).expect_err("they do not belong together");
    }
}
