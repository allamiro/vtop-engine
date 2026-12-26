//! Renewed TLS certificates, taken over without a restart (#727).
//!
//! A process loads the files of a plane once, with [`load`]. [`watch_files`]
//! compares them with what was loaded every minute, by content: Kubernetes
//! swaps the files of a Secret by a symlink. A new certificate and its key take
//! the place of the old ones if whoever accepts the old one accepts the new one
//! too, for all this process can know (`may_replace`). Every new handshake
//! shows it from then on ([`vtop_tls::shown`]), and open connections go on.
//!
//! Everything else waits for a restart, and a WARN says so at once and then
//! every hour, with what to do before it ([`First`]): a certificate of another
//! issuer, with another name or for less, and any change of the CA file. No
//! process can know whom the others trust, so the order in the documentation
//! stays in the operator's hands: first the CA on every node, then the
//! certificates. What cannot be read or used changes nothing either.
//!
//! Planes can load copies of one certificate from different files, and then show
//! one: it is renewed for all of them. A file that still has the old one is said,
//! because a start goes by the file.
//!
//! The files of each plane are read on a thread of their own. A mount that does
//! not answer holds up neither the runtime, nor its end, nor the files on
//! another one.

use crate::certificates::{self, Part, Plane, Reload};
use rustls::client::verify_server_cert_signed_by_trust_anchor;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, UnixTime};
use rustls::server::{ParsedCertificate, WebPkiClientVerifier};
use rustls::sign::CertifiedKey;
use rustls::RootCertStore;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use vtop_tls::shown::{renewable, Shown};
use x509_parser::prelude::{FromDer, GeneralName, X509Certificate};

const LOOK_EVERY: Duration = Duration::from_secs(60);
const SAY_AGAIN: Duration = Duration::from_secs(3600);
pub(crate) const ORDER: &str =
    "https://allamiro.github.io/vtop-engine/deploy/cluster-plane/#renew-the-certificates-in-time";
const ENDPOINT: &str =
    "https://allamiro.github.io/vtop-engine/deploy/cluster-plane/#the-certificate-of-a-metrics-endpoint";

/// Where the certificate of a plane is, its key, and the CAs it accepts others
/// by. A metrics endpoint can go without the last.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Paths {
    pub cert: PathBuf,
    pub key: PathBuf,
    pub ca: Option<PathBuf>,
}

/// What these files hold.
pub struct Files {
    pub chain: Vec<CertificateDer<'static>>,
    pub key: PrivateKeyDer<'static>,
    pub ca: Vec<CertificateDer<'static>>,
}

impl Clone for Files {
    fn clone(&self) -> Self {
        Self {
            chain: self.chain.clone(),
            key: self.key.clone_key(),
            ca: self.ca.clone(),
        }
    }
}

/// Reads the files, with every check a start makes.
pub type Read = fn(&Paths) -> Result<Files, String>;

/// A [`Read`] with no check of its own.
pub fn from_pem_files(paths: &Paths) -> Result<Files, String> {
    Ok(Files {
        chain: certificates_in(&paths.cert)?,
        key: PrivateKeyDer::from_pem_file(&paths.key)
            .map_err(|error| format!("parse key {}: {error}", paths.key.display()))?,
        ca: match &paths.ca {
            Some(ca) => certificates_in(ca)?,
            None => Vec::new(),
        },
    })
}

fn certificates_in(path: &Path) -> Result<Vec<CertificateDer<'static>>, String> {
    let certificates: Vec<_> = CertificateDer::pem_file_iter(path)
        .map_err(|error| format!("open certificates {}: {error}", path.display()))?
        .collect::<Result<_, _>>()
        .map_err(|error| format!("parse certificates {}: {error}", path.display()))?;
    if certificates.is_empty() {
        return Err(format!("no certificates in {}", path.display()));
    }
    Ok(certificates)
}

/// Files this process has loaded, and what became of them.
struct Watched {
    paths: Paths,
    read: Read,
    loaded: Files,
    shown: Arc<Shown>,
    now: Mutex<Now>,
    /// The look that is under way.
    looking: Mutex<Option<Looking>>,
}

/// A look that has started and not ended.
#[derive(Default)]
struct Looking {
    /// When the log last said that it does not end.
    said: Option<Instant>,
}

struct Now {
    /// The planes the files were loaded for.
    planes: Vec<Plane>,
    /// The certificate whose end date those planes have.
    dated: Vec<CertificateDer<'static>>,
    /// The certificate and key that were last taken from the files.
    taken: (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>),
    said: Said,
}

/// Why something was not taken over.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Not {
    /// It cannot be used, or not now.
    Usable(String),
    /// A start takes it, and there is something to do before it.
    WhileRunning(First, String),
    /// The certificate that is shown came from another file, and this one, which
    /// is valid until then, has not changed.
    Behind(String),
    /// A start takes it, and nothing this process has loaded says which CA
    /// signed the certificate in use. Most often that is a metrics endpoint with
    /// no client CA.
    IssuerUnknown(Then),
}

/// What an operator has to do before the restart that takes a change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum First {
    /// Another CA: whoever connects has to trust it.
    TrustTheCa,
    /// Another name, good for less, or an incomplete file: it may be the wrong
    /// one, and the others would refuse this process.
    CheckTheFile,
}

/// What there is to do about an unknown issuer, by what the files hold now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Then {
    /// Put the CA into the file, and restart.
    AddTheCa,
    /// The CA is there. A restart loads it.
    Restart,
    /// There is no CA to add.
    SelfSigned,
}

impl Not {
    fn result(&self) -> Reload {
        match self {
            Self::Usable(_) => Reload::Failed,
            Self::WhileRunning(..) | Self::Behind(_) | Self::IssuerUnknown(_) => {
                Reload::WaitsForRestart
            }
        }
    }
}

static WATCHED: Mutex<Vec<Arc<Watched>>> = Mutex::new(Vec::new());

fn locked<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The files of `plane`, as this process loaded them the first time: the disk is
/// asked once for each set of paths. An endpoint built with them shows the
/// newest certificate that was taken over since.
pub fn load(plane: Plane, paths: &Paths, read: Read) -> Result<Files, String> {
    let known = || {
        let watched = locked(&WATCHED);
        watched.iter().find(|one| one.paths == *paths).cloned()
    };
    let watched = match known() {
        Some(watched) => watched,
        None => {
            let watched = Arc::new(Watched::new(paths, read)?);
            locked(&WATCHED).push(Arc::clone(&watched));
            watched
        }
    };
    let mut now = locked(&watched.now);
    if !now.planes.contains(&plane) {
        let chain = watched.shown.chain();
        if now.planes.is_empty() {
            now.dated.clone_from(&chain);
        }
        now.planes.push(plane);
        certificates::watched(plane);
        certificates::loaded(plane, Part::Cert, &paths.cert, &chain);
        if let Some(ca) = &paths.ca {
            certificates::loaded(plane, Part::Ca, ca, &watched.loaded.ca);
        }
    }
    drop(now);
    Ok(watched.loaded.clone())
}

impl Watched {
    fn new(paths: &Paths, read: Read) -> Result<Self, String> {
        let loaded = read(paths)?;
        let provider = vtop_tls::crypto_provider();
        let shown = renewable(loaded.chain.clone(), loaded.key.clone_key(), &provider);
        let shown = shown.map_err(|error| format!("TLS key {}: {error}", paths.key.display()))?;
        Ok(Self {
            paths: paths.clone(),
            read,
            looking: Mutex::default(),
            now: Mutex::new(Now {
                planes: Vec::new(),
                dated: Vec::new(),
                taken: (loaded.chain.clone(), loaded.key.clone_key()),
                said: Said::default(),
            }),
            loaded,
            shown,
        })
    }

    /// Compare the files with what was loaded, and take a renewed certificate
    /// over. What there is to say in the log.
    fn look(&self, now: impl Fn() -> UnixTime, clock: Instant) -> Vec<String> {
        let before = self.shown.chain();
        // Not under a lock: a read can take for ever.
        let read = (self.read)(&self.paths);
        // Two paths can lead to one certificate that is shown: only one of them
        // changes it at a time.
        static ONE: Mutex<()> = Mutex::new(());
        let _one = locked(&ONE);
        if self.shown.chain() != before {
            // Renewed from another file meanwhile. What was read can be older.
            return Vec::new();
        }
        let mut state = locked(&self.now);
        let mut not = Vec::new();
        match read {
            Err(reason) => not.push(Not::Usable(reason)),
            Ok(files) => {
                // The time now, not when the read began: the certificate can have
                // ended since.
                match self.take(&mut state, &files, now()) {
                    Ok(false) => {}
                    Ok(true) => self.say_renewed(&files.chain[0]),
                    Err(why) => not.extend(why),
                }
                match &self.paths.ca {
                    Some(ca) if files.ca != self.loaded.ca => {
                        not.push(Not::WhileRunning(
                            First::TrustTheCa,
                            format!(
                                "the CA file {} is not the one this process has loaded",
                                ca.display()
                            ),
                        ));
                    }
                    _ => {}
                }
            }
        }
        for result in [Reload::Failed, Reload::WaitsForRestart] {
            if not.iter().any(|why| why.result() == result) {
                for plane in &state.planes {
                    certificates::count(*plane, result);
                }
            }
        }
        state
            .said
            .due(not, clock)
            .map(|why| self.line(why))
            .collect()
    }

    /// Count a renewal for each plane that shows another certificate than before,
    /// and give it the new end date. Another path can have changed it too: see
    /// [`renewable`].
    fn date(&self) {
        let mut state = locked(&self.now);
        let chain = self.shown.chain();
        if state.dated == chain {
            return;
        }
        for plane in &state.planes {
            certificates::count(*plane, Reload::Renewed);
            certificates::shows(*plane, &self.paths.cert, &chain);
        }
        state.dated = chain;
    }

    /// Whether the certificate in `files` is shown from now on, and was not
    /// before.
    fn take(&self, state: &mut Now, files: &Files, now: UnixTime) -> Result<bool, Vec<Not>> {
        let shown = self.shown.chain();
        let is_shown = files.chain == shown;
        if state.taken.0 == files.chain && state.taken.1 == files.key {
            return if is_shown {
                Ok(false)
            } else {
                Err(vec![Not::Behind(end_of(&files.chain[0]))])
            };
        }
        let provider = vtop_tls::crypto_provider();
        let new = CertifiedKey::from_der(files.chain.clone(), files.key.clone_key(), &provider)
            .map_err(|error| vec![Not::Usable(format!("the certificate and its key: {error}"))])?;
        if !is_shown {
            may_replace(&shown, &files.chain, &self.known_ca(), &files.ca, now)?;
            self.shown.renew(new);
        }
        state.taken = (files.chain.clone(), files.key.clone_key());
        Ok(!is_shown)
    }

    /// The CAs loaded for every plane that shows this certificate. They all show
    /// the renewed one, and only one of them may know who signed it.
    fn known_ca(&self) -> Vec<CertificateDer<'static>> {
        let mut known = self.loaded.ca.clone();
        for other in locked(&WATCHED).iter() {
            if Arc::ptr_eq(&other.shown, &self.shown) {
                for ca in &other.loaded.ca {
                    if !known.contains(ca) {
                        known.push(ca.clone());
                    }
                }
            }
        }
        known
    }

    fn say_renewed(&self, leaf: &CertificateDer<'_>) {
        let end = end_of(leaf);
        tracing::info!(
            path = %self.paths.cert.display(),
            "the renewed TLS certificate in {} is taken over. It ends on {end}. New connections \
             show it, and open ones go on",
            self.paths.cert.display()
        );
    }

    fn line(&self, why: Not) -> String {
        let cert = self.paths.cert.display();
        match why {
            Not::Usable(reason) => format!(
                "the TLS files changed or cannot be read, and this process goes on with the \
                 certificate it has: {reason} ({cert}). It looks at them again every minute. A \
                 restart would fail or stop connections until this is put right"
            ),
            Not::WhileRunning(first, reason) => {
                let first = match first {
                    First::TrustTheCa => {
                        "Do not restart before every node and client trusts the CA of the \
                         certificate in the file. The order is in"
                    }
                    First::CheckTheFile => {
                        "After a restart the other nodes and clients may refuse this process. \
                         Check first that it is the right certificate for it. More is in"
                    }
                };
                format!(
                    "a change of the TLS files waits for a restart, and this process goes on \
                     with what it has loaded: {reason} ({cert}). {first} {ORDER}"
                )
            }
            Not::Behind(end) => format!(
                "the TLS certificate in {cert} waits for a restart: this process shows another \
                 one, which was renewed in another file. A restart would show the one in this \
                 file, which is valid until {end}. If that is still the old one, replace it and \
                 its key too. Otherwise there is nothing to do"
            ),
            Not::IssuerUnknown(then) => {
                let then = match then {
                    Then::AddTheCa => {
                        "Put the certificate of the CA that signed the new one behind it in that \
                         file, and restart once. After that, renewals from the same CA are taken \
                         over"
                    }
                    Then::Restart => {
                        "The files have the certificate of its CA now, so one restart is all that \
                         is left. After that, renewals from the same CA are taken over"
                    }
                    Then::SelfSigned => {
                        "The new one is self-signed, and a self-signed certificate always waits \
                         for a restart"
                    }
                };
                format!(
                    "the new TLS certificate in {cert} waits for a restart, and this process goes \
                     on with the one it has: nothing it has loaded says which CA signed that one. \
                     {then}. Whoever connects has to trust the new certificate by then: {ENDPOINT}"
                )
            }
        }
    }
}

/// What was said, and when.
#[derive(Default)]
struct Said(Vec<(Not, Instant)>);

impl Said {
    /// Those that are new, or were last said an hour ago. One that is over is
    /// forgotten.
    fn due(&mut self, not: Vec<Not>, now: Instant) -> impl Iterator<Item = Not> {
        let before = std::mem::take(&mut self.0);
        let mut due = Vec::new();
        for why in not {
            let last = before.iter().find(|(said, _)| *said == why);
            let last = last.map(|(_, at)| *at);
            let again = last.is_none_or(|at| now.saturating_duration_since(at) >= SAY_AGAIN);
            if again {
                due.push(why.clone());
            }
            self.0.push((why, last.filter(|_| !again).unwrap_or(now)));
        }
        due.into_iter()
    }
}

fn end_of(leaf: &CertificateDer<'_>) -> String {
    X509Certificate::from_der(leaf).map_or_else(
        |_| "an unknown date".to_owned(),
        |(_, leaf)| certificates::date(leaf.validity().not_after.timestamp()),
    )
}

/// Whether `new` may take the place of `old` without a restart: whoever accepts
/// `old` must accept `new`. If not, every reason that does not follow from
/// another, with what may be the wrong file first.
///
/// - The same issuer: one certificate, among the CAs this process has loaded or
///   behind the certificate in its own file, whose key has signed both. Its name
///   alone proves nothing, and nor does a CA at the top that both lead to: a
///   peer can trust an intermediate CA only.
/// - The intermediate CAs in the file are the same, byte for byte. A peer may
///   need them as they were.
/// - Each CA this process has loaded that accepts the old one, with what stands
///   behind it, accepts the new one: a peer can trust the CA at the top only,
///   and that one can limit the names. A CA between them can be younger than the
///   old one, so the day that one starts does not answer for the whole chain.
/// - The same Common Name, by which the nodes know each other, as they read it,
///   and every alternative name of the old one.
/// - It is valid now, and for what the old one was: as a server, as a client.
/// - The same kind of key. An older release or another client may not know
///   another one.
///
/// `ca` is what this process has loaded. What the CA file holds by now,
/// `ca_on_disk`, only decides what the operator is told.
fn may_replace(
    old: &[CertificateDer<'static>],
    new: &[CertificateDer<'static>],
    ca: &[CertificateDer<'static>],
    ca_on_disk: &[CertificateDer<'static>],
    now: UnixTime,
) -> Result<(), Vec<Not>> {
    let ([old_leaf, old_rest @ ..], [new_leaf, new_rest @ ..]) = (old, new) else {
        return Err(vec![Not::Usable("a file has no certificate".to_owned())]);
    };
    let (_, new_parsed) = X509Certificate::from_der(new_leaf)
        .map_err(|error| vec![Not::Usable(format!("the new certificate: {error}"))])?;
    let old_parsed: Result<Vec<_>, _> = old
        .iter()
        .map(|one| X509Certificate::from_der(one))
        .collect();
    let Ok(old_parsed) = old_parsed else {
        let why = "the certificate in use cannot be compared with a new one";
        return Err(vec![Not::WhileRunning(First::CheckTheFile, why.to_owned())]);
    };
    let (from, until) = (
        new_parsed.validity().not_before.timestamp(),
        new_parsed.validity().not_after.timestamp(),
    );
    let seconds = i64::try_from(now.as_secs()).unwrap_or(i64::MAX);
    if seconds < from || seconds > until {
        return Err(vec![Not::Usable(format!(
            "the new certificate is valid from {} to {}",
            certificates::date(from),
            certificates::date(until)
        ))]);
    }
    let mut check = names_and_key(&old_parsed[0].1, &new_parsed);
    // If there is a time at which the old chain is accepted, one of these is: it
    // begins when the last certificate it needs does. The CA at the top counts
    // whatever its dates are.
    let starts: Vec<_> = old_parsed
        .iter()
        .map(|(_, one)| u64::try_from(one.validity().not_before.timestamp()).unwrap_or(0))
        .map(|start| UnixTime::since_unix_epoch(Duration::from_secs(start)))
        .collect();
    let start = starts[0];
    let usages = || [Usage::Server, Usage::Client].into_iter();
    let signed_old =
        |issuer: &CertificateDer<'static>, usage| accepts(issuer, old_leaf, &[], usage, start);
    let signed_new =
        |issuer: &CertificateDer<'static>, usage| accepts(issuer, new_leaf, &[], usage, now);
    let issuers = ca.iter().chain(old_rest);
    let issuers: Vec<_> = issuers
        .filter(|issuer| usages().any(|usage| signed_old(issuer, usage)))
        .collect();
    let every_use = |issuer: &CertificateDer<'static>| {
        usages().all(|usage| !signed_old(issuer, usage) || signed_new(issuer, usage))
    };
    let still = |anchor: &CertificateDer<'static>, usage| {
        let accepts_old = |&at: &UnixTime| accepts(anchor, old_leaf, old_rest, usage, at);
        !starts.iter().any(accepts_old) || accepts(anchor, new_leaf, new_rest, usage, now)
    };
    let lacks = subjects(old_rest.iter().filter(|one| !new_rest.contains(one)));
    let alone = new_rest.is_empty() && !old_rest.is_empty();
    if alone {
        check.push(format!(
            "the file has no CA certificate behind the new one, and behind the old one it had: \
             {lacks}"
        ));
    }
    let another = |why: &str| Some(Not::WhileRunning(First::TrustTheCa, why.to_owned()));
    let mut trust = None;
    if issuers.is_empty() {
        let mut there = new_rest.iter().chain(ca_on_disk);
        let then = if there
            .any(|issuer| issuer != new_leaf && usages().any(|usage| signed_new(issuer, usage)))
        {
            Then::Restart
        } else if new_parsed.subject().as_raw() == new_parsed.issuer().as_raw() {
            Then::SelfSigned
        } else {
            Then::AddTheCa
        };
        trust = Some(Not::IssuerUnknown(then));
    } else if !issuers
        .iter()
        .any(|issuer| usages().any(|usage| signed_new(issuer, usage)))
    {
        trust = another("the new certificate was not signed by the CA of the old one");
    } else if !issuers.iter().any(|issuer| every_use(issuer)) {
        check.push(
            "the new certificate is not for every use of the old one, as a server or as a client"
                .to_owned(),
        );
    } else if !lacks.is_empty() {
        if !alone {
            check.push(format!(
                "the file lacks CA certificates that stood behind the old one, or has them in \
                 another version: {lacks}"
            ));
        }
    } else if old_rest != new_rest {
        trust = another("the CA certificates behind the new certificate are others");
    } else if !ca
        .iter()
        .all(|anchor| usages().all(|usage| still(anchor, usage)))
    {
        check.push(
            "a CA this process has loaded accepts the old certificate and not the new one. It \
             may limit the names, or a CA certificate between them has ended"
                .to_owned(),
        );
    }
    let mut not = Vec::new();
    if !check.is_empty() {
        not.push(Not::WhileRunning(First::CheckTheFile, check.join("; ")));
    }
    not.extend(trust);
    if not.is_empty() {
        Ok(())
    } else {
        Err(not)
    }
}

/// What the new certificate has another one of than the old one, whoever signed
/// it.
fn names_and_key(old: &X509Certificate<'_>, new: &X509Certificate<'_>) -> Vec<String> {
    let mut check = Vec::new();
    if common_names(old) != common_names(new) {
        check.push(
            "the new certificate has another Common Name, or one the nodes cannot read".to_owned(),
        );
    }
    let names = alternative_names(new);
    let missing: Vec<String> = alternative_names(old)
        .into_iter()
        .filter(|name| !names.contains(name))
        .map(|name| name.to_string())
        .collect();
    if !missing.is_empty() {
        let missing = missing.join(", ");
        check.push(format!(
            "the new certificate lacks names of the old one: {missing}"
        ));
    }
    // With the curve, which is a part of it: a peer can know one and not another.
    // The length of an RSA key is not.
    if old.public_key().algorithm != new.public_key().algorithm {
        check.push(
            "the new certificate has another kind of key, which an older release or another \
             client may not know"
                .to_owned(),
        );
    }
    check
}

fn subjects<'a>(certificates: impl Iterator<Item = &'a CertificateDer<'static>>) -> String {
    let subjects: Vec<String> = certificates
        .map(|one| match X509Certificate::from_der(one) {
            Ok((_, one)) => one.subject().to_string(),
            Err(_) => "one that cannot be read".to_owned(),
        })
        .collect();
    subjects.join(", ")
}

#[derive(Clone, Copy)]
enum Usage {
    Server,
    Client,
}

/// Whether someone who trusts `anchor` and nothing else accepts `leaf` for
/// `usage` at the time `at`, with the CA certificates `behind` it. With none
/// behind it, `anchor` itself has signed `leaf`.
fn accepts(
    anchor: &CertificateDer<'static>,
    leaf: &CertificateDer<'static>,
    behind: &[CertificateDer<'static>],
    usage: Usage,
    at: UnixTime,
) -> bool {
    let provider = vtop_tls::crypto_provider();
    let mut only = RootCertStore::empty();
    if only.add(anchor.clone()).is_err() {
        return false;
    }
    match usage {
        Usage::Server => ParsedCertificate::try_from(leaf).is_ok_and(|leaf| {
            let algorithms = provider.signature_verification_algorithms.all;
            verify_server_cert_signed_by_trust_anchor(&leaf, &only, behind, at, algorithms).is_ok()
        }),
        Usage::Client => WebPkiClientVerifier::builder_with_provider(Arc::new(only), provider)
            .build()
            .is_ok_and(|verifier| verifier.verify_client_cert(leaf, behind, at).is_ok()),
    }
}

/// Each Common Name as the nodes read it, or its bytes if they cannot.
fn common_names<'a>(certificate: &'a X509Certificate<'_>) -> Vec<Result<&'a str, &'a [u8]>> {
    let names = certificate.subject().iter_common_name();
    names
        .map(|name| name.as_str().map_err(|_| name.as_slice()))
        .collect()
}

fn alternative_names<'a>(certificate: &'a X509Certificate<'_>) -> Vec<&'a GeneralName<'a>> {
    match certificate.subject_alternative_name() {
        Ok(Some(names)) => names.value.general_names.iter().collect(),
        _ => Vec::new(),
    }
}

impl Watched {
    /// [`Watched::look`], with what follows from it for the log and the metrics.
    fn look_now(&self) {
        for line in self.look(UnixTime::now, Instant::now()) {
            tracing::warn!(path = %self.paths.cert.display(), "{line}");
        }
        let all = locked(&WATCHED).clone();
        for watched in all {
            watched.date();
        }
    }

    fn hangs(&self) -> String {
        let Paths { cert, key, ca } = &self.paths;
        let files = [Some(cert), Some(key), ca.as_ref()].into_iter().flatten();
        let files: Vec<_> = files.map(|path| path.display().to_string()).collect();
        format!(
            "reading the TLS files {} takes longer than a minute: their disk or mount does not \
             answer. This process goes on with the certificate it has, and takes no renewed one \
             over from there until it does",
            files.join(", ")
        )
    }
}

/// Look at every file this process has loaded, now.
pub fn look() {
    let all = locked(&WATCHED).clone();
    for watched in all {
        watched.look_now();
    }
}

/// Look at every file this process has loaded, every minute, for ever. A process
/// that serves spawns this once, beside what it serves.
pub async fn watch_files() {
    loop {
        tokio::time::sleep(LOOK_EVERY).await;
        let all = locked(&WATCHED).clone();
        for (path, line) in start_looks(&all, Instant::now()) {
            tracing::warn!(path = %path.display(), "{line}");
        }
    }
}

/// Start a look at each of `all`, on a thread of its own. Where the last one has
/// not ended no other is started, and there is something to say in the log, by
/// the path of the certificate.
fn start_looks(all: &[Arc<Watched>], clock: Instant) -> Vec<(PathBuf, String)> {
    let mut lines = Vec::new();
    for watched in all {
        let mut looking = locked(&watched.looking);
        let line = match looking.as_mut() {
            Some(Looking { said }) => {
                let due = |at| clock.saturating_duration_since(at) >= SAY_AGAIN;
                if !said.is_none_or(due) {
                    continue;
                }
                *said = Some(clock);
                watched.hangs()
            }
            None => {
                *looking = Some(Looking::default());
                drop(looking);
                let look = Look(Arc::clone(watched));
                // Not `spawn_blocking`: a runtime waits for those when it ends.
                let thread = std::thread::Builder::new().name("tls-files".to_owned());
                match thread.spawn(move || look.0.look_now()) {
                    Ok(_) => continue,
                    Err(error) => format!("the TLS files could not be looked at: {error}"),
                }
            }
        };
        lines.push((watched.paths.cert.clone(), line));
    }
    lines
}

/// Ends the look, also if it panicked or its thread did not start.
struct Look(Arc<Watched>);

impl Drop for Look {
    fn drop(&mut self) {
        *locked(&self.0.looking) = None;
    }
}

#[cfg(test)]
mod tests;
