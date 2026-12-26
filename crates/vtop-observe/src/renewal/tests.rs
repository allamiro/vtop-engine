use super::*;
use rcgen::{
    BasicConstraints, CertificateParams, DnType, DnValue, ExtendedKeyUsagePurpose, GeneralSubtree,
    IsCa, Issuer, KeyPair, NameConstraints,
};
use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use vtop_surface::Registry;

const DAY: i64 = 86_400;

type Chain = Vec<CertificateDer<'static>>;

fn now() -> i64 {
    i64::try_from(UnixTime::now().as_secs()).unwrap()
}

/// Set how long a certificate is valid, in Unix seconds.
fn valid(params: &mut CertificateParams, from: i64, until: i64) {
    let start = rcgen::date_time_ymd(1970, 1, 1);
    params.not_before = start + Duration::from_secs(from.try_into().unwrap());
    params.not_after = start + Duration::from_secs(until.try_into().unwrap());
}

struct Authority {
    params: CertificateParams,
    key: KeyPair,
    certificate: CertificateDer<'static>,
    pem: String,
}

impl Authority {
    fn new(name: &str) -> Self {
        Self::by(name, None, None)
    }

    /// One that `above` has signed, or one at the top. With a `limit` it allows
    /// only names below that one.
    fn by(name: &str, above: Option<&Self>, limit: Option<&str>) -> Self {
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.distinguished_name.push(DnType::CommonName, name);
        params.name_constraints = limit.map(|name| NameConstraints {
            permitted_subtrees: vec![GeneralSubtree::DnsName(name.to_owned())],
            excluded_subtrees: Vec::new(),
        });
        let certificate = match above {
            Some(above) => params.signed_by(&key, &above.issuer()).unwrap(),
            None => params.self_signed(&key).unwrap(),
        };
        Self {
            certificate: certificate.der().clone(),
            pem: certificate.pem(),
            params,
            key,
        }
    }

    fn issuer(&self) -> Issuer<'_, &KeyPair> {
        Issuer::from_params(&self.params, &self.key)
    }

    fn sign(
        &self,
        params: &CertificateParams,
    ) -> (CertificateDer<'static>, PrivateKeyDer<'static>) {
        let key = KeyPair::generate().unwrap();
        let certificate = params.signed_by(&key, &self.issuer()).unwrap();
        let key = PrivateKeyDer::Pkcs8(key.serialize_der().into());
        (certificate.der().clone(), key)
    }

    fn leaf(&self, params: &CertificateParams) -> CertificateDer<'static> {
        self.sign(params).0
    }
}

/// A node's certificate: valid now, and for 30 days.
fn node(name: &str, names: &[&str]) -> CertificateParams {
    let names: Vec<String> = names.iter().map(|&name| name.to_owned()).collect();
    let mut params = CertificateParams::new(names).unwrap();
    params.distinguished_name.push(DnType::CommonName, name);
    // rustls refuses a certificate that has no extension at all.
    params.use_authority_key_identifier_extension = true;
    valid(&mut params, now() - DAY, now() + 30 * DAY);
    params
}

fn replace(
    old: &[&CertificateDer<'static>],
    new: &[&CertificateDer<'static>],
    ca: &[&Authority],
) -> Result<(), Vec<Not>> {
    let owned = |chain: &[&CertificateDer<'static>]| -> Chain {
        chain.iter().map(|&one| one.clone()).collect()
    };
    let ca: Chain = ca.iter().map(|ca| ca.certificate.clone()).collect();
    may_replace(&owned(old), &owned(new), &ca, &ca, UnixTime::now())
}

/// Refused until a restart, for one reason that has `why` in it, and with
/// `first` to do before it.
#[track_caller]
fn waits(result: Result<(), Vec<Not>>, first: First, why: &str) {
    match result.as_ref().map_err(Vec::as_slice) {
        Err([Not::WhileRunning(said, reason)]) if *said == first && reason.contains(why) => {}
        other => panic!("{first:?}, {why:?} is not why: {other:?}"),
    }
}

#[test]
fn a_certificate_of_the_same_ca_with_the_same_names_may_take_the_place() {
    let ca = Authority::new("ca");
    let other = Authority::new("other");
    let old = ca.leaf(&node("1", &["a.example", "10.0.0.1"]));
    let new = ca.leaf(&node("1", &["a.example", "10.0.0.1"]));
    assert_eq!(replace(&[&old], &[&new], &[&ca]), Ok(()));
    assert_eq!(replace(&[&old], &[&new], &[&other, &ca]), Ok(()));
    // A name more hurts nobody.
    let more = ca.leaf(&node("1", &["b.example", "10.0.0.1", "a.example"]));
    assert_eq!(replace(&[&old], &[&more], &[&ca]), Ok(()));

    // And after the old one has ended, which is when it is needed most.
    let mut params = node("1", &["a.example", "10.0.0.1"]);
    valid(&mut params, now() - 30 * DAY, now() - DAY);
    let ended = ca.leaf(&params);
    assert_eq!(replace(&[&ended], &[&new], &[&ca]), Ok(()));
}

/// The CA file can hold both the old CA and its successor. The other nodes may
/// not trust the successor yet, and its name can be the same.
#[test]
fn a_certificate_of_another_ca_waits_for_a_restart() {
    let ca = Authority::new("ca");
    let old = ca.leaf(&node("1", &["a.example"]));
    for successor in ["ca", "ca 2"] {
        let successor = Authority::new(successor);
        let new = successor.leaf(&node("1", &["a.example"]));
        let refused = replace(&[&old], &[&new], &[&ca, &successor]);
        waits(
            refused,
            First::TrustTheCa,
            "not signed by the CA of the old one",
        );
        // Nor does it help to bring the CA along.
        let refused = replace(&[&old], &[&new, &successor.certificate], &[&ca]);
        waits(
            refused,
            First::TrustTheCa,
            "not signed by the CA of the old one",
        );
    }
    let new = ca.leaf(&node("1", &["a.example"]));
    let stranger = Authority::new("ca");
    let refused = replace(&[&old], &[&new], &[&stranger]);
    assert_eq!(refused, Err(vec![Not::IssuerUnknown(Then::AddTheCa)]));
    // The name is said here too.
    let another = ca.leaf(&node("2", &["a.example"]));
    let refused = replace(&[&old], &[&another], &[&stranger]).unwrap_err();
    let [Not::WhileRunning(First::CheckTheFile, name), Not::IssuerUnknown(Then::AddTheCa)] =
        refused.as_slice()
    else {
        panic!("{refused:?}");
    };
    assert!(name.contains("another Common Name"), "{name}");
}

/// What the operator of a metrics endpoint reads, step by step, when the process
/// cannot know who signed its certificate.
#[test]
fn an_unknown_issuer_is_said_with_what_is_left_to_do() {
    let ca = Authority::new("ca");
    let alone = |days: i64| Files {
        ca: Vec::new(),
        ..files(&ca, days)
    };
    let with_ca = |mut files: Files| {
        files.chain.push(ca.certificate.clone());
        files
    };
    let old = alone(1);
    let first = watched("unknown", &old);
    let clock = Instant::now();
    let one = |watched: &Watched, files: &Files, what: &str| {
        let said = see(watched, Ok(files.clone()), clock);
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].contains("waits for a restart"), "{said:?}");
        assert!(said[0].contains(what), "{what:?} is not in {said:?}");
        assert!(said[0].contains(ENDPOINT), "{said:?}");
        assert_eq!(watched.shown.chain(), old.chain);
    };
    let restart = "one restart is all that is left";
    let renewed = alone(30);
    one(&first, &renewed, "behind it in that file, and restart once");
    // The CA goes behind it, or into the file of the client CA. Either is new,
    // and said at once.
    one(&first, &with_ca(renewed.clone()), restart);
    let in_the_ca_file = Files {
        ca: vec![ca.certificate.clone()],
        ..renewed.clone()
    };
    let said = see(&first, Ok(in_the_ca_file), clock);
    assert!(
        said.iter().all(|line| !line.contains("behind it")),
        "{said:?}"
    );
    // Or behind the certificate that is in use.
    let second = watched("unknown-2", &old);
    one(&second, &with_ca(old.clone()), restart);

    // After that restart it is taken over.
    let third = watched("unknown-3", &with_ca(renewed));
    let next = with_ca(alone(60));
    assert_eq!(see(&third, Ok(next.clone()), clock), [""; 0]);
    assert_eq!(third.shown.chain(), next.chain);

    let key = KeyPair::generate().unwrap();
    let itself = node("1", &["a.example"]).self_signed(&key).unwrap();
    let itself = Files {
        chain: vec![itself.der().clone()],
        key: PrivateKeyDer::Pkcs8(key.serialize_der().into()),
        ca: Vec::new(),
    };
    one(&first, &itself, "a self-signed certificate always waits");
}

#[test]
fn a_certificate_with_other_names_waits_for_a_restart() {
    let ca = Authority::new("ca");
    let old = ca.leaf(&node("1", &["a.example", "10.0.0.1"]));
    let another = ca.leaf(&node("2", &["a.example", "10.0.0.1"]));
    waits(
        replace(&[&old], &[&another], &[&ca]),
        First::CheckTheFile,
        "another Common Name",
    );
    let without = ca.leaf(&node("1", &["a.example"]));
    waits(
        replace(&[&old], &[&without], &[&ca]),
        First::CheckTheFile,
        "lacks names of the old one: IPAddress(",
    );
    // The nodes read a name of another kind than UTF-8 or ASCII as none, so the
    // same letters are not the same name.
    let mut params = node("1", &["a.example", "10.0.0.1"]);
    let teletex = DnValue::TeletexString("1".try_into().unwrap());
    params.distinguished_name.push(DnType::CommonName, teletex);
    let unread = ca.leaf(&params);
    waits(
        replace(&[&old], &[&unread], &[&ca]),
        First::CheckTheFile,
        "another Common Name",
    );
    let printable = DnValue::PrintableString("1".try_into().unwrap());
    params
        .distinguished_name
        .push(DnType::CommonName, printable);
    assert_eq!(replace(&[&old], &[&ca.leaf(&params)], &[&ca]), Ok(()));
    let none = ca.leaf(&node("1", &[]));
    waits(
        replace(&[&old], &[&none], &[&ca]),
        First::CheckTheFile,
        "DNSName(a.example)",
    );
}

/// A peer can trust the intermediate CA alone, so the CA above it proves
/// nothing.
#[test]
fn an_intermediate_ca_is_the_issuer_and_must_stay_the_same() {
    let root = Authority::new("root");
    let first = Authority::by("intermediate", Some(&root), None);
    let second = Authority::by("intermediate", Some(&root), None);
    let params = node("1", &["a.example"]);
    let (old, new) = (first.leaf(&params), first.leaf(&params));
    let behind = &first.certificate;
    assert_eq!(replace(&[&old, behind], &[&new, behind], &[&root]), Ok(()));
    // Without it, a peer that trusts only the root refuses the certificate, and
    // it trusts that one already.
    waits(
        replace(&[&old, behind], &[&new], &[&root]),
        First::CheckTheFile,
        "has no CA certificate behind the new one, and behind the old one it had: CN=intermediate",
    );
    // The CA was given a new certificate, with the same name and key.
    let mut again = first.params.clone();
    valid(&mut again, now() - DAY, now() + 900 * DAY);
    let again = again.signed_by(&first.key, &root.issuer()).unwrap();
    waits(
        replace(&[&old, behind], &[&new, again.der()], &[&root]),
        First::CheckTheFile,
        "or has them in another version: CN=intermediate",
    );
    waits(
        replace(
            &[&old, behind],
            &[&new, behind, &root.certificate],
            &[&root],
        ),
        First::TrustTheCa,
        "behind the new certificate",
    );
    let other = second.leaf(&params);
    waits(
        replace(&[&old, behind], &[&other, &second.certificate], &[&root]),
        First::TrustTheCa,
        "not signed by the CA of the old one",
    );
    // Alone in the file it is refused also by a peer that trusts the root. That is
    // said first, whoever signed it.
    let refused = replace(&[&old, behind], &[&other], &[&root]).unwrap_err();
    let [Not::WhileRunning(First::CheckTheFile, alone), Not::WhileRunning(First::TrustTheCa, issuer)] =
        refused.as_slice()
    else {
        panic!("{refused:?}");
    };
    assert!(alone.contains("has no CA certificate behind"), "{alone}");
    assert!(issuer.contains("not signed by the CA"), "{issuer}");
    // The root signed one of them itself.
    let direct = root.leaf(&params);
    waits(
        replace(&[&old, behind], &[&direct, behind], &[&root]),
        First::TrustTheCa,
        "not signed by the CA of the old one",
    );
}

/// A peer can also trust the CA at the top alone, and that one can limit the
/// names. The intermediate CA has signed both, so its signature does not show it.
#[test]
fn a_name_that_a_loaded_ca_does_not_allow_waits_for_a_restart() {
    let root = Authority::by("root", None, Some("a.example"));
    let below = Authority::by("intermediate", Some(&root), None);
    let behind = &below.certificate;
    let old = below.leaf(&node("1", &["a.example"]));
    let allowed = below.leaf(&node("1", &["a.example", "also.a.example"]));
    let more = below.leaf(&node("1", &["a.example", "b.example"]));
    let to = |new: &CertificateDer<'static>, ca: &Authority| {
        replace(&[&old, behind], &[new, behind], &[ca])
    };
    assert_eq!(to(&allowed, &root), Ok(()));
    waits(
        to(&more, &root),
        First::CheckTheFile,
        "It may limit the names",
    );
    // A process that has loaded only the intermediate CA cannot know it.
    assert_eq!(to(&more, &below), Ok(()));
}

/// The CA between can have a certificate that is younger than the old one of the
/// node. On the day the old one starts nobody accepts that chain yet, but it is
/// accepted now.
#[test]
fn a_ca_younger_than_the_old_certificate_does_not_hide_what_the_top_allows() {
    let root = Authority::by("root", None, Some("a.example"));
    let below = Authority::by("intermediate", Some(&root), None);
    let mut younger = below.params.clone();
    valid(&mut younger, now() - DAY, now() + 900 * DAY);
    let younger = younger.signed_by(&below.key, &root.issuer()).unwrap();
    let mut params = node("1", &["a.example"]);
    valid(&mut params, now() - 5 * DAY, now() + DAY);
    let old = below.leaf(&params);
    let allowed = below.leaf(&node("1", &["a.example", "also.a.example"]));
    let more = below.leaf(&node("1", &["a.example", "b.example"]));
    // One that nobody needs, from before both, changes nothing.
    for needless in [None, Some(&root.certificate)] {
        let to = |new| {
            let behind = |leaf| -> Vec<&CertificateDer<'static>> {
                [leaf, younger.der()].into_iter().chain(needless).collect()
            };
            replace(&behind(&old), &behind(new), &[&root])
        };
        assert_eq!(to(&allowed), Ok(()));
        waits(to(&more), First::CheckTheFile, "It may limit the names");
    }
    // What cannot be read has no date to go by.
    let unread = CertificateDer::from(vec![0]);
    waits(
        replace(&[&old, &unread], &[&allowed, &unread], &[&below]),
        First::CheckTheFile,
        "cannot be compared",
    );
}

/// An older release or another client may know one kind of key and not the other.
#[test]
fn another_kind_of_key_waits_for_a_restart() {
    let ca = Authority::new("ca");
    let of = |key: KeyPair| {
        let params = node("1", &["a.example"]);
        let certificate = params.signed_by(&key, &ca.issuer()).unwrap();
        certificate.der().clone()
    };
    let rsa = |size| of(KeyPair::generate_rsa_for(&rcgen::PKCS_RSA_SHA256, size).unwrap());
    let p256 = of(KeyPair::generate_for(&rcgen::PKCS_ECDSA_P256_SHA256).unwrap());
    let p384 = of(KeyPair::generate_for(&rcgen::PKCS_ECDSA_P384_SHA384).unwrap());
    let ed25519 = of(KeyPair::generate_for(&rcgen::PKCS_ED25519).unwrap());
    let (short, long) = (rsa(rcgen::RsaKeySize::_2048), rsa(rcgen::RsaKeySize::_3072));
    for (old, new) in [
        (&p256, &p384),
        (&p256, &ed25519),
        (&short, &p256),
        (&p256, &short),
    ] {
        let refused = replace(&[old], &[new], &[&ca]);
        waits(refused, First::CheckTheFile, "another kind of key");
    }
    assert_eq!(replace(&[&short], &[&long], &[&ca]), Ok(()));
    assert_eq!(replace(&[&p384], &[&p384], &[&ca]), Ok(()));
}

/// The operator reads what fits the reason. The order for a new CA does not help
/// where the CA is the same: it is trusted already, and after a restart the
/// others would refuse the process all the same.
#[test]
fn the_advice_fits_the_reason() {
    let (ca, successor) = (Authority::new("ca"), Authority::new("ca"));
    let old = files(&ca, 1);
    let with = |change: fn(&mut CertificateParams)| {
        let mut params = node("1", &["a.example"]);
        change(&mut params);
        let (leaf, key) = ca.sign(&params);
        Files {
            chain: vec![leaf],
            key,
            ca: old.ca.clone(),
        }
    };
    let another_name = with(|params| params.distinguished_name.push(DnType::CommonName, "2"));
    let fewer_names = with(|params| params.subject_alt_names.clear());
    let for_less = with(|params| {
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    });
    let another_ca = Files {
        ca: old.ca.clone(),
        ..files(&successor, 30)
    };
    let above = Authority::new("above");
    let below = Authority::by("below", Some(&above), None);
    let mut old_below = files(&below, 1);
    old_below.ca = vec![above.certificate.clone()];
    old_below.chain.push(below.certificate.clone());
    let alone = Files {
        ca: old_below.ca.clone(),
        ..files(&below, 30)
    };
    let mut more_behind = files(&ca, 30);
    more_behind.chain.push(ca.certificate.clone());
    let ca_file = Files {
        ca: vec![successor.certificate.clone()],
        ..old.clone()
    };
    const TRUST: &str = "before every node and client trusts the CA";
    const CHECK: &str = "may refuse this process. Check first that it is the right certificate";
    for (old, new, advice, wrong) in [
        (&old, another_ca, TRUST, CHECK),
        (&old, more_behind, TRUST, CHECK),
        (&old, ca_file, TRUST, CHECK),
        (&old, another_name, CHECK, TRUST),
        (&old, fewer_names, CHECK, TRUST),
        (&old, for_less, CHECK, TRUST),
        (&old_below, alone, CHECK, TRUST),
    ] {
        let watched = watched("advice", old);
        let said = see(&watched, Ok(new), Instant::now());
        assert_eq!(said.len(), 1, "{said:?}");
        assert!(said[0].contains("waits for a restart"), "{said:?}");
        assert!(said[0].contains(advice), "{said:?}");
        assert!(!said[0].contains(wrong), "{said:?}");
        assert_eq!(watched.shown.chain(), old.chain);
    }
}

/// A file from another cluster: to trust its CA would not help. What may be the
/// wrong file comes first.
#[test]
fn every_reason_is_said() {
    let (ca, another) = (Authority::new("ca"), Authority::new("another"));
    let old = ca.leaf(&node("1", &["a.example"]));
    let new = another.leaf(&node("2", &["b.example"]));
    let refused = replace(&[&old], &[&new], &[&ca]).unwrap_err();
    let [Not::WhileRunning(First::CheckTheFile, names), Not::WhileRunning(First::TrustTheCa, issuer)] =
        refused.as_slice()
    else {
        panic!("{refused:?}");
    };
    assert!(names.contains("another Common Name"), "{names}");
    assert!(names.contains("DNSName(a.example)"), "{names}");
    assert!(issuer.contains("not signed by the CA"), "{issuer}");
}

#[test]
fn a_certificate_that_is_good_for_less_waits_for_a_restart() {
    use ExtendedKeyUsagePurpose::{ClientAuth, ServerAuth};
    let ca = Authority::new("ca");
    let with = |usages: &[ExtendedKeyUsagePurpose]| {
        let mut params = node("1", &["a.example"]);
        params.extended_key_usages = usages.to_vec();
        ca.leaf(&params)
    };
    let (server, client) = (with(&[ServerAuth]), with(&[ClientAuth]));
    let both = with(&[ServerAuth, ClientAuth]);
    let any = with(&[]);
    for (old, new) in [
        (&both, &server),
        (&both, &client),
        (&any, &server),
        (&server, &client),
    ] {
        waits(
            replace(&[old], &[new], &[&ca]),
            First::CheckTheFile,
            "not for every use",
        );
    }
    for (old, new) in [
        (&server, &both),
        (&client, &both),
        (&server, &server),
        (&both, &any),
    ] {
        assert_eq!(replace(&[old], &[new], &[&ca]), Ok(()));
    }
}

#[test]
fn a_certificate_that_is_not_valid_now_is_not_used() {
    let ca = Authority::new("ca");
    let old = ca.leaf(&node("1", &["a.example"]));
    for (from, until) in [(-2, -1), (1, 2)] {
        let mut params = node("1", &["a.example"]);
        valid(&mut params, now() + from * DAY, now() + until * DAY);
        let new = ca.leaf(&params);
        match replace(&[&old], &[&new], &[&ca]).unwrap_err().as_slice() {
            [Not::Usable(reason)] => assert!(reason.contains("is valid from"), "{reason}"),
            other => panic!("{other:?}"),
        }
    }
}

/// What the files hold, by their paths.
static DISK: Mutex<Option<HashMap<String, Result<Files, String>>>> = Mutex::new(None);

fn from_disk(paths: &Paths) -> Result<Files, String> {
    let disk = locked(&DISK);
    disk.as_ref().unwrap()[&format!("{paths:?}")].clone()
}

fn put(paths: &Paths, files: Result<Files, String>) {
    let mut disk = locked(&DISK);
    disk.get_or_insert_default()
        .insert(format!("{paths:?}"), files);
}

fn paths(name: &str) -> Paths {
    Paths {
        cert: PathBuf::from(format!("/{name}.pem")),
        key: PathBuf::from(format!("/{name}-key.pem")),
        ca: Some(PathBuf::from("/ca.pem")),
    }
}

/// A certificate for node 1 that ends in `days`.
fn files(ca: &Authority, days: i64) -> Files {
    let mut params = node("1", &["a.example"]);
    valid(&mut params, now() - DAY, now() + days * DAY);
    let (leaf, key) = ca.sign(&params);
    Files {
        chain: vec![leaf],
        key,
        ca: vec![ca.certificate.clone()],
    }
}

fn watched(name: &str, first: &Files) -> Watched {
    put(&paths(name), Ok(first.clone()));
    Watched::new(&paths(name), from_disk).unwrap()
}

/// Look at what the files hold now.
fn see(watched: &Watched, files: Result<Files, String>, clock: Instant) -> Vec<String> {
    put(&watched.paths, files);
    watched.look(UnixTime::now, clock)
}

#[test]
fn a_look_takes_a_renewed_certificate_over() {
    let ca = Authority::new("ca");
    let (old, new) = (files(&ca, 1), files(&ca, 30));
    let watched = watched("renewed", &old);
    let clock = Instant::now();
    assert_eq!(see(&watched, Ok(old.clone()), clock), [""; 0]);
    assert_eq!(watched.shown.chain(), old.chain);
    assert_eq!(see(&watched, Ok(new.clone()), clock), [""; 0]);
    assert_eq!(watched.shown.chain(), new.chain);
    // The next one is compared with the one that is shown.
    let next = files(&ca, 60);
    assert_eq!(see(&watched, Ok(next.clone()), clock), [""; 0]);
    assert_eq!(watched.shown.chain(), next.chain);
}

/// Two planes can have copies of one certificate, and the second copy is
/// written later.
#[test]
fn a_file_that_has_not_changed_brings_no_old_certificate_back() {
    let ca = Authority::new("ca");
    let (old, new) = (files(&ca, 1), files(&ca, 30));
    let (first, second) = (watched("first", &old), watched("second", &old));
    let clock = Instant::now();
    see(&first, Ok(new.clone()), clock);
    // It is said, because a restart goes by the file, and that one ends first.
    let said = see(&second, Ok(old.clone()), clock);
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].contains("in /second.pem waits for a restart: this process shows another one"),
        "{said:?}"
    );
    let end = certificates::date(end_of(&old.chain[0]));
    assert!(
        said[0].contains(&format!(
            "valid until {end}. If that is still the old one, replace it"
        )),
        "{said:?}"
    );
    assert_eq!(second.shown.chain(), new.chain);
    assert_eq!(see(&second, Ok(new.clone()), clock), [""; 0]);
    assert_eq!(first.shown.chain(), new.chain);
}

/// A read can hang for long, and what it brings can be older than what another
/// copy has brought since.
#[test]
fn a_read_from_before_a_renewal_is_dropped() {
    static MEANWHILE: Mutex<Option<(Watched, Files)>> = Mutex::new(None);
    fn slow(paths: &Paths) -> Result<Files, String> {
        let files = from_disk(paths);
        if let Some((other, newest)) = locked(&MEANWHILE).take() {
            assert_eq!(see(&other, Ok(newest), Instant::now()), [""; 0]);
        }
        files
    }
    let ca = Authority::new("ca");
    let (old, older, newest) = (files(&ca, 1), files(&ca, 20), files(&ca, 30));
    let other = watched("quick", &old);
    put(&paths("slow"), Ok(old));
    let first = Watched::new(&paths("slow"), slow).unwrap();
    *locked(&MEANWHILE) = Some((other, newest.clone()));
    let clock = Instant::now();
    assert_eq!(see(&first, Ok(older), clock), [""; 0]);
    assert_eq!(first.shown.chain(), newest.chain);
    assert_eq!(see(&first, Ok(newest.clone()), clock), [""; 0]);
    assert_eq!(first.shown.chain(), newest.chain);
}

/// A read can also hang until the certificate it brings has ended.
#[test]
fn a_certificate_that_ended_during_the_read_is_not_taken_over() {
    static READ: AtomicBool = AtomicBool::new(false);
    fn slow(paths: &Paths) -> Result<Files, String> {
        READ.store(true, Ordering::SeqCst);
        from_disk(paths)
    }
    let ca = Authority::new("ca");
    let (old, new) = (files(&ca, 30), files(&ca, 1));
    put(&paths("ended"), Ok(old.clone()));
    let watched = Watched::new(&paths("ended"), slow).unwrap();
    put(&paths("ended"), Ok(new.clone()));
    READ.store(false, Ordering::SeqCst);
    // Two days pass during the read.
    let time = || {
        let days = if READ.load(Ordering::SeqCst) { 2 } else { 0 };
        let seconds = u64::try_from(now() + days * DAY).unwrap();
        UnixTime::since_unix_epoch(Duration::from_secs(seconds))
    };
    let clock = Instant::now();
    let said = watched.look(time, clock);
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].contains("the new certificate is valid from"),
        "{said:?}"
    );
    assert_eq!(watched.shown.chain(), old.chain);
    // Nothing else is wrong with it.
    assert_eq!(watched.look(UnixTime::now, clock), [""; 0]);
    assert_eq!(watched.shown.chain(), new.chain);
}

#[test]
fn files_that_cannot_be_used_change_nothing() {
    let ca = Authority::new("ca");
    let (old, new) = (files(&ca, 1), files(&ca, 30));
    let watched = watched("unusable", &old);
    let clock = Instant::now();
    // Between the writing of the certificate and that of its key.
    let half = Files {
        key: old.key.clone_key(),
        ..new.clone()
    };
    let said = see(&watched, Ok(half), clock);
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].contains("the certificate and its key"), "{said:?}");
    let said = see(&watched, Err("no such file".to_owned()), clock);
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].contains("goes on with the certificate it has: no such file"),
        "{said:?}"
    );
    assert_eq!(watched.shown.chain(), old.chain);
    assert_eq!(see(&watched, Ok(new.clone()), clock), [""; 0]);
    assert_eq!(watched.shown.chain(), new.chain);
}

/// The documented order for a new CA: first the CA on every node, each
/// restarted, and only then the certificates.
#[test]
fn a_new_ca_is_said_at_once_and_then_every_hour_and_taken_by_nobody() {
    let (ca, successor) = (Authority::new("ca"), Authority::new("ca"));
    let old = files(&ca, 1);
    let watched = watched("new-ca", &old);
    let clock = Instant::now();
    let trusts_both = |files: Files| Files {
        ca: vec![ca.certificate.clone(), successor.certificate.clone()],
        ..files
    };
    let said = see(&watched, Ok(trusts_both(old.clone())), clock);
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].contains("the CA file /ca.pem is not the one"),
        "{said:?}"
    );
    assert!(
        said[0].contains("waits for a restart") && said[0].contains(ORDER),
        "{said:?}"
    );

    // One that comes from the CA in use is taken all the same.
    let renewed = files(&ca, 30);
    let said = see(&watched, Ok(trusts_both(renewed.clone())), clock);
    assert_eq!(said, [""; 0], "it was said a moment ago");
    assert_eq!(watched.shown.chain(), renewed.chain);

    let too_early = trusts_both(files(&successor, 60));
    let said = see(&watched, Ok(too_early.clone()), clock);
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(
        said[0].contains("not signed by the CA of the old one"),
        "{said:?}"
    );
    assert_eq!(watched.shown.chain(), renewed.chain);

    let hour = Duration::from_secs(3600);
    let later = |after: Duration| see(&watched, Ok(too_early.clone()), clock + after);
    assert_eq!(later(hour - Duration::from_secs(1)), [""; 0]);
    assert_eq!(later(hour).len(), 2);
    assert_eq!(later(hour + Duration::from_secs(60)), [""; 0]);
    // What is put right and wrong again is new.
    assert_eq!(see(&watched, Ok(renewed), clock + hour), [""; 0]);
    assert_eq!(later(hour + Duration::from_secs(120)).len(), 2);
}

/// For the tests that call [`look`] and read the process's own metrics. Each
/// has a plane of its own.
static PROCESS: Mutex<()> = Mutex::new(());

/// The value of one series of the process's own metrics.
fn value(series: &str) -> i64 {
    let registry = Registry::new_custom(Some("vtop".into()), None).unwrap();
    certificates::register(&registry).unwrap();
    certificates::register_reloads(&registry).unwrap();
    let text = prometheus::TextEncoder::new()
        .encode_to_string(&registry.gather())
        .unwrap();
    let line = text.lines().find_map(|line| line.strip_prefix(series));
    let value = line.unwrap_or_else(|| panic!("no {series} in {text}"));
    value.trim().parse().unwrap()
}

fn counts(plane: &str) -> [i64; 3] {
    ["renewed", "waits_for_restart", "failed"].map(|result| {
        value(&format!(
            "vtop_tls_certificate_reloads_total{{plane=\"{plane}\",result=\"{result}\"}}"
        ))
    })
}

fn end(plane: &str, part: &str) -> i64 {
    value(&format!(
        "vtop_tls_certificate_not_after_timestamp_seconds{{part=\"{part}\",plane=\"{plane}\"}}"
    ))
}

fn end_of(certificate: &CertificateDer<'_>) -> i64 {
    let (_, certificate) = X509Certificate::from_der(certificate).unwrap();
    certificate.validity().not_after.timestamp()
}

/// The way of a process: [`load`] for each plane, [`look`], and its metrics.
#[test]
fn a_loaded_plane_is_looked_at_and_counted() {
    let _one = locked(&PROCESS);
    let ca = Authority::new("ca");
    let (old, new) = (files(&ca, 100), files(&ca, 200));
    let paths = paths("process");
    put(&paths, Ok(old.clone()));
    load(Plane::LeaseAdmin, &paths, from_disk).unwrap();

    assert_eq!(
        (counts("lease_admin"), end("lease_admin", "cert")),
        ([0, 0, 0], end_of(&old.chain[0]))
    );
    look();
    assert_eq!(counts("lease_admin"), [0, 0, 0]);

    put(&paths, Ok(new.clone()));
    look();
    look();
    assert_eq!(
        (counts("lease_admin"), end("lease_admin", "cert")),
        ([1, 0, 0], end_of(&new.chain[0]))
    );
    // An endpoint that is built later is built with what was loaded first,
    // and shows the new certificate.
    let again = load(Plane::LeaseAdmin, &paths, |_| {
        panic!("the disk is asked once")
    })
    .unwrap();
    assert_eq!(again.chain, old.chain);
    let provider = vtop_tls::crypto_provider();
    let shown = vtop_tls::shown::shown(again.chain, again.key, &provider).unwrap();
    assert_eq!(shown.chain(), new.chain);

    put(&paths, Err("no such file".to_owned()));
    look();
    look();
    assert_eq!(counts("lease_admin"), [1, 0, 2]);
    put(&paths, Ok(files(&Authority::new("ca"), 300)));
    look();
    // The certificate and the CA: it is one look.
    assert_eq!(
        (counts("lease_admin"), end("lease_admin", "cert")),
        ([1, 1, 2], end_of(&new.chain[0]))
    );
}

/// A metrics endpoint, from its files: both dates, and a renewed certificate in
/// the next handshake. With no client CA, the CA behind the certificate proves
/// who signed it.
#[test]
fn a_metrics_endpoint_shows_its_renewed_certificate() {
    let _one = locked(&PROCESS);
    let ca = Authority::new("ca");
    let root = tempfile::tempdir().unwrap();
    // Write a new certificate and key into `dir`, with `behind` after it.
    let write = |dir: &Path, days: i64, behind: &str| {
        let mut params = node("metrics", &["localhost"]);
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        valid(&mut params, now() - DAY, now() + days * DAY);
        let key = KeyPair::generate().unwrap();
        let certificate = params.signed_by(&key, &ca.issuer()).unwrap();
        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(dir.join("cert.pem"), certificate.pem() + behind).unwrap();
        std::fs::write(dir.join("key.pem"), key.serialize_pem()).unwrap();
        certificate.der().clone()
    };
    let acceptor = |dir: &Path, client_ca: Option<&Path>| {
        let (cert, key) = (dir.join("cert.pem"), dir.join("key.pem"));
        let settings = crate::TlsSettings::from_pem_files(&cert, &key, client_ca);
        settings.unwrap().acceptor().unwrap()
    };
    // Whoever connects trusts the CA, and shows a certificate if asked for one.
    let shows = |acceptor: &tokio_rustls::TlsAcceptor| {
        let mut roots = RootCertStore::empty();
        roots.add(ca.certificate.clone()).unwrap();
        let (certificate, key) = ca.sign(&node("scraper", &["scraper"]));
        let provider = vtop_tls::crypto_provider();
        let client = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(roots)
            .with_client_auth_cert(vec![certificate], key)
            .unwrap();
        let connector = tokio_rustls::TlsConnector::from(Arc::new(client));
        let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
        let (near, far) = tokio::io::duplex(1 << 16);
        let runtime = tokio::runtime::Builder::new_current_thread().build();
        let (accepted, connected) = runtime
            .unwrap()
            .block_on(async { tokio::join!(acceptor.accept(near), connector.connect(name, far)) });
        accepted.unwrap();
        let connected = connected.unwrap();
        connected.get_ref().1.peer_certificates().unwrap()[0].clone()
    };

    let dir = root.path().join("mutual");
    let first = write(&dir, 100, "");
    std::fs::write(dir.join("ca.pem"), &ca.pem).unwrap();
    let mutual = acceptor(&dir, Some(&dir.join("ca.pem")));
    let ends = || (end("metrics", "cert"), end("metrics", "ca"));
    let ca_end = end_of(&ca.certificate);
    assert_eq!(ends(), (end_of(&first), ca_end));
    assert_eq!(shows(&mutual), first);
    let second = write(&dir, 200, "");
    look();
    assert_eq!(ends(), (end_of(&second), ca_end));
    assert_eq!(shows(&mutual), second);

    let (alone, behind) = (root.path().join("alone"), root.path().join("behind"));
    let old = write(&alone, 300, "");
    write(&behind, 300, &ca.pem);
    let (unproved, proved) = (acceptor(&alone, None), acceptor(&behind, None));
    let before = counts("metrics");
    write(&alone, 400, "");
    let new = write(&behind, 400, &ca.pem);
    look();
    assert_eq!(shows(&unproved), old, "nothing says who signed it");
    assert_eq!(shows(&proved), new);
    let [renewed, waits, failed] = before;
    assert_eq!(counts("metrics"), [renewed + 1, waits + 1, failed]);
}

/// Two planes can start with copies of one certificate, and each copy is renewed
/// on its own. They show the same one then, and both have its date.
#[test]
fn every_plane_has_the_date_of_what_it_shows() {
    let _one = locked(&PROCESS);
    let ca = Authority::new("ca");
    let old = files(&ca, 100);
    let (first, second) = (paths("copy-1"), paths("copy-2"));
    for (plane, paths) in [(Plane::Native, &first), (Plane::Replica, &second)] {
        put(paths, Ok(old.clone()));
        load(plane, paths, from_disk).unwrap();
    }
    put(&first, Ok(files(&ca, 200)));
    put(&second, Ok(files(&ca, 300)));
    look();
    let provider = vtop_tls::crypto_provider();
    let shown = vtop_tls::shown::shown(old.chain, old.key, &provider).unwrap();
    let date = end_of(&shown.chain()[0]);
    assert!(date > now() + 150 * DAY, "it was renewed");
    assert_eq!(
        (end("native", "cert"), end("replica", "cert")),
        (date, date)
    );
    // Each showed the first one and then the second.
    assert_eq!(
        (counts("native"), counts("replica")),
        ([2, 0, 0], [2, 0, 0])
    );
    // The first file has not the one that is shown.
    look();
    assert_eq!(
        (counts("native"), counts("replica")),
        ([2, 1, 0], [2, 0, 0])
    );
    put(&first, Ok(files(&ca, 400)));
    look();
    assert_eq!(
        (counts("native"), counts("replica")),
        ([3, 1, 0], [3, 1, 0])
    );
}

/// Two planes have one pair of files, and only one of them has loaded the CA. It
/// does not matter which of the two looks first, and nothing waits for a restart.
/// The other one can be a metrics endpoint with no client CA.
#[test]
fn planes_that_show_one_certificate_share_what_they_know_of_its_issuer() {
    let _one = locked(&PROCESS);
    let (ca, stranger) = (Authority::new("ca"), Authority::new("stranger"));
    let stranger = (
        Some(PathBuf::from("/stranger.pem")),
        vec![stranger.certificate.clone()],
    );
    for (name, order, other) in [
        ("pair-1", [0, 1], stranger.clone()),
        ("pair-2", [1, 0], stranger),
        ("pair-3", [1, 0], (None, Vec::new())),
    ] {
        let knows = paths(name);
        let does_not = Paths {
            ca: other.0,
            ..paths(name)
        };
        let set = |days: i64| {
            let files = files(&ca, days);
            put(&knows, Ok(files.clone()));
            let without = Files {
                ca: other.1.clone(),
                ..files.clone()
            };
            put(&does_not, Ok(without));
            files
        };
        set(100);
        let planes = [(Plane::MetaPeer, &knows), (Plane::MetaAdmin, &does_not)];
        for one in order {
            load(planes[one].0, planes[one].1, from_disk).unwrap();
        }
        let before = (counts("meta_peer"), counts("meta_admin"));
        let new = set(200);
        look();
        look();
        let after = |[renewed, waits, failed]: [i64; 3]| [renewed + 1, waits, failed];
        assert_eq!(
            (counts("meta_peer"), counts("meta_admin")),
            (after(before.0), after(before.1)),
            "{name}"
        );
        let all = locked(&WATCHED).clone();
        let shows = all.iter().filter(|one| one.paths.cert == knows.cert);
        let shows: Vec<_> = shows.map(|one| one.shown.chain()).collect();
        assert_eq!(shows, [new.chain.clone(), new.chain]);
    }
}

/// A mount that does not answer blocks a read for ever. That must not take a
/// thread of the runtime, nor a new thread every minute, nor keep the files on
/// another disk from being looked at.
#[test]
fn a_read_that_hangs_holds_up_nothing_and_is_said() {
    static READS: AtomicUsize = AtomicUsize::new(0);
    static ANSWERS: AtomicBool = AtomicBool::new(true);
    fn hangs(paths: &Paths) -> Result<Files, String> {
        READS.fetch_add(1, Ordering::SeqCst);
        while !ANSWERS.load(Ordering::SeqCst) {
            std::thread::sleep(Duration::from_millis(5));
        }
        from_disk(paths)
    }
    #[track_caller]
    fn wait_until(what: &str, done: impl Fn() -> bool) {
        let until = Instant::now() + Duration::from_secs(20);
        while !done() {
            assert!(Instant::now() < until, "not so: {what}");
            std::thread::sleep(Duration::from_millis(5));
        }
    }
    let minute = Duration::from_secs(60);
    assert_eq!((LOOK_EVERY, SAY_AGAIN), (minute, 60 * minute));
    let ca = Authority::new("ca");
    let (old, new, others) = (files(&ca, 100), files(&ca, 200), files(&ca, 300));
    put(&paths("stuck"), Ok(old.clone()));
    let stuck = Arc::new(Watched::new(&paths("stuck"), hangs).unwrap());
    let other = Arc::new(watched("answers", &files(&ca, 100)));
    ANSWERS.store(false, Ordering::SeqCst);
    put(&paths("stuck"), Ok(new.clone()));
    put(&paths("answers"), Ok(others.clone()));

    let both = [Arc::clone(&stuck), Arc::clone(&other)];
    let clock = Instant::now();
    let ended = |watched: &Watched| locked(&watched.looking).is_none();
    assert!(start_looks(&both, clock).is_empty());
    wait_until("the other look ends", || ended(&other));
    assert_eq!(other.shown.chain(), others.chain);
    let said = start_looks(&both, clock + minute);
    assert_eq!(said.len(), 1, "{said:?}");
    assert_eq!(said[0].0, Path::new("/stuck.pem"));
    let line = &said[0].1;
    assert!(
        line.contains("/stuck.pem, /stuck-key.pem, /ca.pem takes longer than a minute"),
        "{line}"
    );
    assert!(line.contains("does not answer"), "{line}");
    wait_until("the other look ends", || ended(&other));
    let said = start_looks(&both, clock + 2 * minute);
    assert!(said.is_empty(), "once an hour is enough: {said:?}");
    wait_until("the other look ends", || ended(&other));
    assert_eq!(start_looks(&both, clock + 61 * minute).len(), 1);
    // One at the start, and one that hangs.
    assert_eq!(READS.load(Ordering::SeqCst), 2);
    assert_eq!(stuck.shown.chain(), old.chain);

    ANSWERS.store(true, Ordering::SeqCst);
    wait_until("both looks end", || ended(&stuck) && ended(&other));
    assert_eq!(stuck.shown.chain(), new.chain);
    assert!(start_looks(&both, clock + 62 * minute).is_empty());
    wait_until("it is looked at again", || {
        READS.load(Ordering::SeqCst) == 3
    });
}

#[test]
fn a_path_is_loaded_once_for_all_its_planes() {
    let ca = Authority::new("ca");
    let paths = paths("shared");
    put(&paths, Ok(files(&ca, 100)));
    let watched = || {
        let all = locked(&WATCHED);
        let of = |one: &&Arc<Watched>| one.paths.cert == Path::new("/shared.pem");
        let found: Vec<_> = all.iter().filter(of).cloned().collect();
        drop(all);
        assert_eq!(found.len(), 1);
        let now = locked(&found[0].now);
        now.planes.clone()
    };
    for plane in [Plane::MetaPeer, Plane::MetaAdmin, Plane::MetaPeer] {
        load(plane, &paths, from_disk).unwrap();
    }
    assert_eq!(watched(), [Plane::MetaPeer, Plane::MetaAdmin]);
}
