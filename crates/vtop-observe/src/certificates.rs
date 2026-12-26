//! When the TLS certificates this process has loaded end (#727).
//!
//! A process reads its certificates when it starts, and [`crate::renewal`] puts
//! a renewed one in the place of the one it shows. A certificate that ends
//! stops new connections that use it, and nothing used to say so before.
//! Whoever loads a certificate file hands what it read to [`loaded`]. That
//! keeps the end date, serves it as
//! `vtop_tls_certificate_not_after_timestamp_seconds{plane, part}`, and logs a
//! WARN when the date is near. [`remind_daily`] logs it again every day.
//!
//! It is the date of what was loaded, never of what the file holds by now: a
//! file that was renewed on disk does not help a process that has not taken it
//! over.
//!
//! Nothing here can fail a load. A certificate whose date cannot be read is
//! said in the log, and the process goes on as it did before.

use prometheus::{IntCounterVec, IntGaugeVec, Opts};
use rustls::pki_types::CertificateDer;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use vtop_surface::Registry;
use x509_parser::prelude::{FromDer, X509Certificate};

/// The gauge, without the registry's prefix.
pub const NOT_AFTER: &str = "tls_certificate_not_after_timestamp_seconds";
/// The counter of looks at a changed file, without the registry's prefix.
pub const RELOADS: &str = "tls_certificate_reloads_total";

const DAY: i64 = 86_400;
/// How long before its end a certificate is warned about. The alert
/// `VtopCertificateEndsSoon` waits for the same moment.
const WARN_BEFORE: i64 = 14 * DAY;
const REMIND_EVERY: Duration = Duration::from_secs(DAY as u64);

/// What a certificate is used for, as the `plane` label.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Plane {
    /// Between metadata nodes: the listener and the calls to the peers.
    MetaPeer,
    /// The admin listener of a metadata node.
    MetaAdmin,
    /// A data node's calls to the metadata nodes.
    LeaseAdmin,
    /// Between data nodes: the listener and the calls to the other replicas.
    Replica,
    /// The produce and fetch listener of a data node.
    Native,
    /// The endpoint of `/metrics`, of a node or of the engine.
    Metrics,
}

impl Plane {
    fn as_label(self) -> &'static str {
        match self {
            Self::MetaPeer => "meta_peer",
            Self::MetaAdmin => "meta_admin",
            Self::LeaseAdmin => "lease_admin",
            Self::Replica => "replica",
            Self::Native => "native",
            Self::Metrics => "metrics",
        }
    }
}

/// Which of a plane's files, as the `part` label.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Part {
    /// The certificate this process shows, with its chain.
    Cert,
    /// The CA certificates it accepts others by.
    Ca,
}

impl Part {
    fn as_label(self) -> &'static str {
        match self {
            Self::Cert => "cert",
            Self::Ca => "ca",
        }
    }
}

/// What came of a file that is not the one loaded, as the `result` label.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reload {
    /// Its certificate is shown now.
    Renewed,
    /// Only a start of the process takes it.
    WaitsForRestart,
    /// It cannot be used, or not now.
    Failed,
}

impl Reload {
    const ALL: [Self; 3] = [Self::Renewed, Self::WaitsForRestart, Self::Failed];

    fn as_label(self) -> &'static str {
        match self {
            Self::Renewed => "renewed",
            Self::WaitsForRestart => "waits_for_restart",
            Self::Failed => "failed",
        }
    }
}

/// One file as it was loaded.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Loaded {
    plane: Plane,
    part: Part,
    path: PathBuf,
    /// The earliest end of the certificates in it, in Unix seconds. `None` if
    /// no date could be read.
    not_after: Option<i64>,
}

/// One log line, and the file it is about.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Warning {
    path: PathBuf,
    text: String,
}

struct Certificates {
    gauge: IntGaugeVec,
    reloads: IntCounterVec,
    loaded: Mutex<Vec<Loaded>>,
}

impl Certificates {
    fn new() -> Self {
        let gauge = IntGaugeVec::new(
            Opts::new(
                NOT_AFTER,
                "When the first of the TLS certificates this process has loaded for a plane \
                 ends, in Unix seconds. part is cert (the certificate it shows, with its chain) \
                 or ca (the CA certificates it accepts others by)",
            ),
            &["plane", "part"],
        )
        .expect("a static gauge definition");
        let reloads = IntCounterVec::new(
            Opts::new(
                RELOADS,
                "What came of looking at a plane's TLS files, every minute that they are not \
                 what this process has loaded: renewed (the new certificate is shown now), \
                 waits_for_restart (the files have one that only a start takes) or failed (the \
                 files cannot be read or used). A read that hangs is not counted: the log has it",
            ),
            &["plane", "result"],
        )
        .expect("a static counter definition");
        Self {
            gauge,
            reloads,
            loaded: Mutex::default(),
        }
    }

    /// Keep what was read from `path`, and return what to say about it now.
    fn load(
        &self,
        plane: Plane,
        part: Part,
        path: &Path,
        certificates: &[CertificateDer<'_>],
        now: i64,
    ) -> Vec<Warning> {
        let ends: Vec<i64> = certificates.iter().filter_map(not_after).collect();
        let file = Loaded {
            plane,
            part,
            path: path.to_owned(),
            not_after: ends.iter().min().copied(),
        };
        let mut loaded = self.loaded.lock().unwrap_or_else(|e| e.into_inner());
        if loaded.contains(&file) {
            return Vec::new();
        }
        // Nodes use one file for several planes: it is said once.
        let said = loaded.iter().any(|other| {
            (other.part, &other.path, other.not_after) == (part, &file.path, file.not_after)
        });
        loaded.push(file.clone());
        // The first end of all that was loaded for the plane. If it was loaded
        // twice, the later date alone would hide the earlier one: a certificate
        // goes out of use only by `renew`.
        let first = loaded
            .iter()
            .filter(|other| (other.plane, other.part) == (plane, part))
            .filter_map(|other| other.not_after)
            .min();
        if let Some(first) = first {
            self.gauge
                .with_label_values(&[plane.as_label(), part.as_label()])
                .set(first);
        }
        drop(loaded);
        if said {
            return Vec::new();
        }
        let unread = certificates.len() - ends.len();
        let unread = (unread > 0).then(|| Warning {
            path: path.to_owned(),
            text: format!(
                "the end date of {unread} of the {} certificates in {} could not be read. The \
                 file is used as before, but nothing will warn before they end: check them with \
                 `openssl x509 -enddate -noout -in <file>`",
                certificates.len(),
                path.display()
            ),
        });
        unread.into_iter().chain(file.warning(now)).collect()
    }

    /// The certificate from `path` is no longer shown on `plane`, but this one.
    fn renew(
        &self,
        plane: Plane,
        path: &Path,
        certificates: &[CertificateDer<'_>],
        now: i64,
    ) -> Vec<Warning> {
        let mut loaded = self.loaded.lock().unwrap_or_else(|e| e.into_inner());
        loaded.retain(|file| {
            (file.plane, file.part, file.path.as_path()) != (plane, Part::Cert, path)
        });
        drop(loaded);
        self.load(plane, Part::Cert, path, certificates, now)
    }

    /// What there is to say on a later day, once for each file.
    fn due(&self, now: i64) -> Vec<Warning> {
        let loaded = self.loaded.lock().unwrap_or_else(|e| e.into_inner());
        let mut due = Vec::new();
        for warning in loaded.iter().filter_map(|file| file.warning(now)) {
            if !due.contains(&warning) {
                due.push(warning);
            }
        }
        due
    }

    async fn remind(&self, every: Duration, say: impl Fn(&Warning)) {
        loop {
            tokio::time::sleep(every).await;
            for warning in self.due(unix_now()) {
                say(&warning);
            }
        }
    }
}

impl Loaded {
    fn warning(&self, now: i64) -> Option<Warning> {
        let not_after = self.not_after?;
        let left = not_after.saturating_sub(now);
        if left > WARN_BEFORE {
            return None;
        }
        let path = self.path.display();
        let date = date(not_after);
        let when = if left < 0 {
            format!("ended on {date}")
        } else {
            format!("ends on {date}, in {}", days_and_hours(left))
        };
        let text = match self.part {
            Part::Cert if self.plane == Plane::Metrics => format!(
                "a TLS certificate in {path} {when}. This process has loaded it and goes on with \
                 it. Once it has ended, every node and client that checks it refuses new \
                 connections. Replace the file and restart this process: a new file alone \
                 changes nothing"
            ),
            Part::Cert => format!(
                "a TLS certificate in {path} {when}. Once it has ended, every node and client \
                 that checks it refuses new connections. Replace the certificate and its key. A \
                 new certificate from the same CA with the same names is taken over within a \
                 minute, and the log says so. Any other waits for a restart, and the log says \
                 what to check before it"
            ),
            Part::Ca => format!(
                "a CA certificate in {path} {when}. This process goes on accepting certificates \
                 from that CA after its end, but other programs may not. If the CA is still in \
                 use, add its successor to the file and restart this process before any \
                 certificate comes from the new CA. If it is not, remove it from the file and \
                 restart"
            ),
        };
        Some(Warning {
            path: self.path.clone(),
            text,
        })
    }
}

fn not_after(certificate: &CertificateDer<'_>) -> Option<i64> {
    let (_, certificate) = X509Certificate::from_der(certificate).ok()?;
    Some(certificate.validity().not_after.timestamp())
}

pub(crate) fn date(unix_seconds: i64) -> String {
    chrono::DateTime::from_timestamp(unix_seconds, 0).map_or_else(
        || format!("Unix second {unix_seconds}"),
        |date| date.format("%Y-%m-%d %H:%M:%S UTC").to_string(),
    )
}

fn days_and_hours(seconds: i64) -> String {
    format!("{} days and {} hours", seconds / DAY, seconds % DAY / 3600)
}

fn unix_now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs() as i64)
}

fn process() -> &'static Certificates {
    static PROCESS: OnceLock<Certificates> = OnceLock::new();
    PROCESS.get_or_init(Certificates::new)
}

fn warn(warning: &Warning) {
    tracing::warn!(path = %warning.path.display(), "{}", warning.text);
}

/// Report certificates this process has just read from `path` and will use.
pub fn loaded(plane: Plane, part: Part, path: &Path, certificates: &[CertificateDer<'_>]) {
    for warning in process().load(plane, part, path, certificates, unix_now()) {
        warn(&warning);
    }
}

/// Report that `plane` shows these certificates now, and no longer what was
/// loaded from `path` before.
pub(crate) fn shows(plane: Plane, path: &Path, certificates: &[CertificateDer<'_>]) {
    for warning in process().renew(plane, path, certificates, unix_now()) {
        warn(&warning);
    }
}

pub(crate) fn count(plane: Plane, result: Reload) {
    let labels = [plane.as_label(), result.as_label()];
    process().reloads.with_label_values(&labels).inc();
}

/// The files of `plane` are looked at from now on: its counts start at zero.
pub(crate) fn watched(plane: Plane) {
    for result in Reload::ALL {
        let labels = [plane.as_label(), result.as_label()];
        process().reloads.with_label_values(&labels);
    }
}

/// Serve the process's end dates in `registry`. No series exists until a
/// certificate is loaded.
pub fn register(registry: &Registry) -> Result<(), prometheus::Error> {
    registry.register(Box::new(process().gauge.clone()))
}

/// Serve what came of the files that changed, in a process that looks at them
/// ([`crate::renewal`]).
pub fn register_reloads(registry: &Registry) -> Result<(), prometheus::Error> {
    registry.register(Box::new(process().reloads.clone()))
}

/// Log the certificates that are near their end once a day, for ever. A
/// process that serves spawns this once, beside what it serves.
pub async fn remind_daily() {
    process().remind(REMIND_EVERY, warn).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 1_800_000_000;
    const CERT: &str = "/etc/vtop/node.pem";

    /// A certificate that ends at `not_after`.
    fn ends(not_after: i64) -> CertificateDer<'static> {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
        params.not_after =
            rcgen::date_time_ymd(1970, 1, 1) + Duration::from_secs(not_after.try_into().unwrap());
        params.self_signed(&key).unwrap().der().clone()
    }

    fn series(certificates: &Certificates) -> Vec<String> {
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        registry
            .register(Box::new(certificates.gauge.clone()))
            .unwrap();
        lines(&registry)
    }

    fn lines(registry: &Registry) -> Vec<String> {
        prometheus::TextEncoder::new()
            .encode_to_string(&registry.gather())
            .unwrap()
            .lines()
            .filter(|line| line.contains(NOT_AFTER) && !line.starts_with('#'))
            .map(str::to_owned)
            .collect()
    }

    fn cert(plane: &str, part: &str, not_after: i64) -> String {
        format!("vtop_{NOT_AFTER}{{part=\"{part}\",plane=\"{plane}\"}} {not_after}")
    }

    /// The first end counts, in a chain and among several CAs, and the two
    /// files of a plane are told apart.
    #[test]
    fn the_gauge_has_the_first_end_of_a_file() {
        let certificates = Certificates::new();
        assert_eq!(series(&certificates), [""; 0]);
        let (far, near) = (NOW + 90 * DAY, NOW + 30 * DAY);
        let path = Path::new(CERT);
        let chain = [ends(far), ends(near)];
        certificates.load(Plane::Replica, Part::Cert, path, &chain, NOW);
        let cas = [ends(far + 1), ends(far + 2)];
        certificates.load(Plane::Replica, Part::Ca, path, &cas, NOW);
        assert_eq!(
            series(&certificates),
            [
                cert("replica", "ca", far + 1),
                cert("replica", "cert", near)
            ]
        );
    }

    /// Another load of a plane leaves the endpoints alone that were built
    /// before. Its date must not take the place of the one that ends first,
    /// until the certificate is replaced where it is shown.
    #[test]
    fn a_renewed_file_does_not_hide_the_certificate_still_in_use() {
        let certificates = Certificates::new();
        let (old, new) = (NOW + DAY, NOW + 90 * DAY);
        let path = Path::new(CERT);
        let first = certificates.load(Plane::Replica, Part::Cert, path, &[ends(old)], NOW);
        assert_eq!(first.len(), 1, "{first:?}");
        let renewed = certificates.load(Plane::Replica, Part::Cert, path, &[ends(new)], NOW);
        assert_eq!(renewed, []);
        assert_eq!(series(&certificates), [cert("replica", "cert", old)]);
        assert_eq!(certificates.due(NOW), first, "and it is still warned about");

        let ca = NOW + 40 * DAY;
        certificates.load(Plane::Replica, Part::Ca, path, &[ends(ca)], NOW);
        assert_eq!(
            certificates.renew(Plane::Replica, path, &[ends(new)], NOW),
            []
        );
        assert_eq!(
            series(&certificates),
            [cert("replica", "ca", ca), cert("replica", "cert", new)]
        );
        assert_eq!(certificates.due(NOW), []);
    }

    #[test]
    fn a_certificate_is_warned_about_from_14_days_before_its_end() {
        let certificates = Certificates::new();
        let not_after = NOW + 20 * DAY;
        let load = |plane, now| {
            certificates.load(plane, Part::Cert, Path::new(CERT), &[ends(not_after)], now)
        };
        assert_eq!(load(Plane::MetaPeer, NOW), []);
        // One file for two planes is said once.
        assert_eq!(load(Plane::MetaAdmin, NOW), []);
        assert_eq!(certificates.due(not_after - 14 * DAY - 1), []);
        for (now, when) in [
            (not_after - 14 * DAY, "in 14 days and 0 hours"),
            (not_after - 5 * 3600, "in 0 days and 5 hours"),
            (not_after, "in 0 days and 0 hours"),
        ] {
            let due = certificates.due(now);
            assert_eq!(due.len(), 1, "{due:?}");
            assert!(
                due[0]
                    .text
                    .contains(&format!("{CERT} ends on 2027-02-04 08:00:00 UTC, {when}. ")),
                "{due:?}"
            );
        }
        let ended = certificates.due(not_after + 1);
        assert_eq!(ended.len(), 1, "{ended:?}");
        assert!(
            ended[0]
                .text
                .contains(&format!("{CERT} ended on 2027-02-04 08:00:00 UTC. ")),
            "{ended:?}"
        );
        assert_eq!(ended[0].path, Path::new(CERT));
    }

    /// What rustls takes and this parser does not must not stop a start.
    #[test]
    fn a_certificate_without_a_readable_date_is_said_and_changes_nothing_else() {
        let certificates = Certificates::new();
        let odd = || CertificateDer::from(vec![0x30, 0x03, 0x02, 0x01, 0x01]);
        let path = Path::new(CERT);
        let said = certificates.load(Plane::Native, Part::Cert, path, &[odd()], NOW);
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(
            said[0]
                .text
                .contains("1 of the 1 certificates in /etc/vtop/node.pem"),
            "{said:?}"
        );
        assert_eq!(series(&certificates), [""; 0]);
        // The one beside it still counts.
        let end = NOW + 40 * DAY;
        let said = certificates.load(Plane::Native, Part::Ca, path, &[odd(), ends(end)], NOW);
        assert_eq!(said.len(), 1, "{said:?}");
        assert_eq!(series(&certificates), [cert("native", "ca", end)]);
    }

    #[tokio::test]
    async fn a_certificate_near_its_end_is_said_again_and_again() {
        let certificates = Certificates::new();
        let end = unix_now() + DAY;
        certificates.load(
            Plane::Native,
            Part::Cert,
            Path::new(CERT),
            &[ends(end)],
            NOW,
        );
        let (said, mut heard) = tokio::sync::mpsc::unbounded_channel();
        let remind = certificates.remind(Duration::from_millis(5), |warning: &Warning| {
            said.send(warning.text.clone()).unwrap();
        });
        tokio::select! {
            () = remind => unreachable!("it goes on for ever"),
            () = async {
                for _ in 0..3 {
                    let next = tokio::time::timeout(Duration::from_secs(10), heard.recv());
                    assert!(next.await.expect("a reminder").unwrap().contains(CERT));
                }
            } => {}
        }
        assert_eq!(REMIND_EVERY, Duration::from_secs(24 * 60 * 60));
    }

    /// The endpoint reports both of its files, in the process's own gauge.
    #[test]
    fn the_metrics_endpoint_reports_what_it_loaded() {
        let dir = tempfile::tempdir().unwrap();
        let file = |name: &str| dir.path().join(name);
        let (cert_end, ca_end) = (NOW + 300 * DAY, NOW + 400 * DAY);
        let write = |name: &str, not_after: i64| {
            let key = rcgen::KeyPair::generate().unwrap();
            let mut params = rcgen::CertificateParams::new(vec!["localhost".to_owned()]).unwrap();
            params.not_after = rcgen::date_time_ymd(1970, 1, 1)
                + Duration::from_secs(not_after.try_into().unwrap());
            std::fs::write(file(name), params.self_signed(&key).unwrap().pem()).unwrap();
            std::fs::write(file("key.pem"), key.serialize_pem()).unwrap();
        };
        write("ca.pem", ca_end);
        write("cert.pem", cert_end);
        crate::TlsSettings::from_pem_files(
            &file("cert.pem"),
            &file("key.pem"),
            Some(&file("ca.pem")),
        )
        .unwrap();
        let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
        register(&registry).unwrap();
        let mut lines = lines(&registry);
        lines.retain(|line| line.contains("plane=\"metrics\""));
        assert_eq!(
            lines,
            [
                cert("metrics", "ca", ca_end),
                cert("metrics", "cert", cert_end)
            ]
        );
    }
}
