//! ML-DSA manifest signatures, the reading side: what a signature covers, the
//! outcomes, the bounds, the key files and the configuration.
//!
//! `pq-0.4-ml-dsa-65.json` was made by `scripts/compat/pq_manifest_oracle.py`
//! and OpenSSL, not by this crate, so the tests on it do not only show that
//! the code agrees with itself. The tests that sign need the `pq-signatures`
//! feature; the rest run without it too.

use serde_json::{json, Value};
use std::path::Path;
use vtop_core::checksum::sha256_bytes;
use vtop_core::config::VtopConfig;
use vtop_core::manifest::pq::{
    signature_input, PqAlg, PqField, PqInvalid, PqNotChecked, PqOutcome, PqPublicKey,
    PqUnsupported, PqVerifier,
};
use vtop_core::manifest::{ManifestMacKey, ParsedManifest};

const GOLDEN: &[u8] = include_bytes!("fixtures/manifests/pq-0.4-ml-dsa-65.json");
const GOLDEN_KEY: &str = include_str!("fixtures/manifests/pq-0.4-ml-dsa-65.pub");
const GOLDEN_INPUT: &str = include_str!("fixtures/manifests/pq-0.4-ml-dsa-65.signed-input.hex");
const GOLDEN_KEY_ID: &str = "archive-2026";
/// As OpenSSL and the script print it.
const GOLDEN_FINGERPRINT: &str = "a642d8d326a40be1";
/// The fixture key every signed manifest in the directory uses.
const MAC_KEY: [u8; 32] = [0x11; 32];

fn golden() -> Value {
    serde_json::from_slice(GOLDEN).unwrap()
}

fn golden_key() -> PqPublicKey {
    PqPublicKey::from_pem(GOLDEN_KEY).unwrap()
}

/// A verifier with this key and no id: it checks whatever a manifest names.
fn any_id(key: PqPublicKey) -> PqVerifier {
    PqVerifier::new(vec![key], false).unwrap()
}

fn with_id(id: &str, key: PqPublicKey) -> PqVerifier {
    PqVerifier::new(vec![key.with_id(id).unwrap()], false).unwrap()
}

fn parse(doc: &Value) -> ParsedManifest {
    ParsedManifest::from_slice(&serde_json::to_vec(doc).unwrap()).unwrap()
}

/// The canonical bytes as v0.8.0 computed them, copied rather than called:
/// serde_json's maps are sorted, and it knows no `pq_signature`.
fn v080_canonical(doc: &Value) -> Vec<u8> {
    let mut doc = doc.clone();
    doc["manifest"]["sha256"] = json!("");
    if doc["manifest"].get("mac").is_some() {
        doc["manifest"]["mac"] = json!("");
    }
    serde_json::to_vec(&doc).unwrap()
}

/// Recompute the self-hash and the MAC, as someone who holds the MAC key
/// could after changing a field.
fn reseal(mut doc: Value) -> Value {
    let auth = v080_canonical(&doc);
    doc["manifest"]["sha256"] = json!(sha256_bytes(&auth));
    if doc["manifest"].get("mac").is_some() {
        doc["manifest"]["mac"] =
            json!(blake3::keyed_hash(&MAC_KEY, &auth).to_hex().to_string());
    }
    doc
}

fn mac_ok(doc: &Value) -> bool {
    let key = ManifestMacKey::from_hex(&hex::encode(MAC_KEY)).unwrap();
    parse(doc).verify_authentication(Some(&key)).is_ok()
}

fn set_signature(doc: &Value, member: &str, value: Value) -> Value {
    let mut doc = doc.clone();
    doc["manifest"]["pq_signature"][member] = value;
    doc
}

/// U2. The bytes signed are the ones the format describes, computed by
/// another program from the same document.
#[test]
fn the_signature_input_is_the_golden_one() {
    let want = hex::decode(GOLDEN_INPUT.split_whitespace().collect::<String>()).unwrap();
    let got = signature_input(&golden(), "ML-DSA-65", GOLDEN_KEY_ID).unwrap();
    assert_eq!(got, want);
    // The signature is not part of what it signs.
    let mut unsigned = golden();
    unsigned["manifest"]
        .as_object_mut()
        .unwrap()
        .remove("pq_signature");
    let got = signature_input(&unsigned, "ML-DSA-65", GOLDEN_KEY_ID).unwrap();
    assert_eq!(got, want);
    // Nor are the two values that cannot be known yet.
    unsigned["manifest"]["sha256"] = json!("other");
    unsigned["manifest"]["mac"] = json!("other");
    let got = signature_input(&unsigned, "ML-DSA-65", GOLDEN_KEY_ID).unwrap();
    assert_eq!(got, want);
}

/// M1. A reader from before signatures passes a manifest that carries one:
/// its self-hash and its MAC cover the member like any other.
#[test]
fn a_reader_that_does_not_know_the_member_still_authenticates_the_manifest() {
    let doc = golden();
    let auth = v080_canonical(&doc);
    assert_eq!(doc["manifest"]["sha256"], json!(sha256_bytes(&auth)));
    assert_eq!(
        doc["manifest"]["mac"],
        json!(blake3::keyed_hash(&MAC_KEY, &auth).to_hex().to_string())
    );
    assert!(mac_ok(&doc));
}

/// U4. A signature cannot be taken off without the MAC key: the self-hash and
/// the MAC cover it.
#[test]
fn removing_the_signature_is_absent_and_breaks_the_hash_and_the_mac() {
    let mut doc = golden();
    doc["manifest"]
        .as_object_mut()
        .unwrap()
        .remove("pq_signature");
    let parsed = parse(&doc);
    assert_eq!(parsed.verify_pq(&any_id(golden_key())), PqOutcome::Absent);
    assert!(parsed.verify_self_hash().is_err());
    assert!(!mac_ok(&doc));
}

/// U10. A 0.1 to 0.3 manifest never carries one, whatever its bytes say: the
/// legacy hash does not cover the member.
#[test]
fn a_legacy_manifest_has_no_signature() {
    let mut doc: Value =
        serde_json::from_slice(include_bytes!("fixtures/manifests/v0.8.0-signed.json")).unwrap();
    assert_eq!(doc["version"], "0.3");
    for member in [golden()["manifest"]["pq_signature"].clone(), json!(7)] {
        doc["manifest"]["pq_signature"] = member;
        let parsed = parse(&doc);
        assert_eq!(parsed.pq_field(), &PqField::Absent);
        assert_eq!(parsed.verify_pq(&any_id(golden_key())), PqOutcome::Absent);
        assert!(mac_ok(&doc), "the legacy scheme is unchanged");
    }
}

/// U7. An algorithm from a newer release is not a bad signature, and the
/// manifest itself still authenticates. The longest NIST names are over this
/// format's 16 bytes, and are still newer rather than malformed.
#[test]
fn an_unknown_algorithm_is_unsupported() {
    for (alg, shown) in [
        ("ML-DSA-99", "ML-DSA-99"),
        ("ml-dsa-65", "ml-dsa-65"),
        ("SLH-DSA-SHA2-128s", "SLH-DSA-SHA2-128"),
    ] {
        let doc = reseal(set_signature(&golden(), "alg", json!(alg)));
        let parsed = parse(&doc);
        let outcome = parsed.verify_pq(&any_id(golden_key()));
        assert_eq!(
            outcome,
            PqOutcome::Unsupported(PqUnsupported::UnknownAlgorithm(shown.into()))
        );
        assert_eq!(
            outcome.to_string(),
            format!(
                "PRESENT, NOT VERIFIED (algorithm \"{shown}\" is newer than this build)"
            )
        );
        assert!(parsed.verify_self_hash().is_ok());
        assert!(mac_ok(&doc));
    }
}

/// U8. A member this build does not know makes the signature a newer one,
/// even when the members it does know look wrong.
#[test]
fn an_unknown_member_is_unsupported() {
    let extra = set_signature(&golden(), "context", json!("later"));
    for doc in [extra.clone(), set_signature(&extra, "sig", json!([1, 2]))] {
        assert_eq!(
            parse(&doc).verify_pq(&any_id(golden_key())),
            PqOutcome::Unsupported(PqUnsupported::UnknownMember)
        );
    }
}

/// U9. Every malformed shape parses, names its fault and verifies nothing,
/// and what is over a bound is dropped before it is decoded.
#[test]
fn a_malformed_signature_has_a_named_outcome() {
    let doc = golden();
    let whole = |value: Value| {
        let mut doc = golden();
        doc["manifest"]["pq_signature"] = value;
        doc
    };
    let sig = doc["manifest"]["pq_signature"]["sig"].as_str().unwrap();
    let chars = |n: usize| json!("A".repeat(n));
    let malformed = |doc: Value| match parse(&doc).verify_pq(&any_id(golden_key())) {
        PqOutcome::Invalid(PqInvalid::Malformed(_)) => {}
        other => panic!("{other:?} for {}", doc["manifest"]["pq_signature"]),
    };
    for value in [json!("x"), json!([]), json!(null), json!(1), json!({})] {
        malformed(whole(value));
    }
    for member in ["alg", "key_id", "sig"] {
        for value in [json!(null), json!(7), json!(["ML-DSA-65"])] {
            malformed(set_signature(&doc, member, value));
        }
        let mut without = doc.clone();
        without["manifest"]["pq_signature"]
            .as_object_mut()
            .unwrap()
            .remove(member);
        malformed(without);
    }
    malformed(set_signature(&doc, "alg", json!("")));
    malformed(set_signature(&doc, "key_id", json!("")));
    malformed(set_signature(&doc, "key_id", json!("k".repeat(65))));

    for (value, why) in [
        (json!(format!("{sig}=")), PqInvalid::BadBase64),
        (json!(format!("+/{}", &sig[2..])), PqInvalid::BadBase64),
        (json!(format!(" {}", &sig[1..])), PqInvalid::BadBase64),
        (json!("A"), PqInvalid::BadBase64),
        (json!(""), PqInvalid::BadLength),
        // One byte, then one short of and one over ML-DSA-65's.
        (chars(2), PqInvalid::BadLength),
        (chars(4411), PqInvalid::BadLength),
        (chars(4414), PqInvalid::BadLength),
        // 4628 bytes, the longest that is decoded, one over, and far over.
        (chars(6171), PqInvalid::BadLength),
        (chars(6256), PqInvalid::BadLength),
        (chars(6257), PqInvalid::BadLength),
        (chars(100_000), PqInvalid::BadLength),
    ] {
        let len = value.as_str().unwrap().len();
        let parsed = parse(&set_signature(&doc, "sig", value));
        assert_eq!(
            parsed.verify_pq(&any_id(golden_key())),
            PqOutcome::Invalid(why),
            "{len} characters"
        );
        // Without a key too: no key could make it right.
        assert!(matches!(
            parsed.verify_pq(&PqVerifier::default()),
            PqOutcome::Invalid(_)
        ));
        // The bound is applied when the field is read, not when it is used.
        let kept = matches!(parsed.pq_field(), PqField::Present { .. });
        assert_eq!(kept, len <= 6256, "{len} characters");
    }

    // An id the format allows and a config would not: escaped in the report.
    let doc = set_signature(&doc, "key_id", json!("a\n\u{1b}[31mb"));
    let outcome = parse(&doc).verify_pq(&with_id("archive-2026", golden_key()));
    let text = outcome.to_string();
    assert!(!text.contains(['\n', '\u{1b}']), "{text:?}");
    assert!(!outcome.is_verified());
}

/// U12. One variant is a verified signature. The match has no wildcard, so a
/// new variant does not compile until someone decides here.
#[test]
fn only_verified_counts_as_verified() {
    let outcomes = [
        PqOutcome::Verified {
            alg: PqAlg::MlDsa65,
            key_id: "k".into(),
            key_fp: "f".into(),
        },
        PqOutcome::Absent,
        PqOutcome::NotChecked(PqNotChecked::NoKeyGiven),
        PqOutcome::NotChecked(PqNotChecked::BuildWithoutPqSupport),
        PqOutcome::Unsupported(PqUnsupported::UnknownAlgorithm("x".into())),
        PqOutcome::Unsupported(PqUnsupported::UnknownMember),
        PqOutcome::UnknownKey { key_id: "k".into() },
        PqOutcome::Invalid(PqInvalid::WrongSignature),
    ];
    for outcome in outcomes {
        // (verified, fails without require)
        let (verified, fails) = match outcome {
            PqOutcome::Verified { .. } => (true, false),
            PqOutcome::Absent => (false, false),
            PqOutcome::NotChecked(_) => (false, false),
            PqOutcome::Unsupported(_) => (false, false),
            PqOutcome::UnknownKey { .. } => (false, false),
            PqOutcome::Invalid(_) => (false, true),
        };
        assert_eq!(outcome.is_verified(), verified, "{outcome:?}");
        assert_eq!(outcome.fails(false), fails, "{outcome:?}");
        assert_eq!(outcome.fails(true), !verified, "{outcome:?}");
        // The word itself: "not verified" must not read as a pass either.
        assert_eq!(
            outcome.to_string().starts_with("VERIFIED"),
            verified,
            "{outcome}"
        );
        assert_eq!(outcome.as_str() == "verified", verified, "{outcome:?}");
    }
}

/// U11. Without a key a signature is present and not verified. A build
/// without the feature says so, with a key and without one.
#[test]
fn a_signature_nobody_can_check_is_not_checked() {
    let parsed = parse(&golden());
    let why = if cfg!(feature = "pq-signatures") {
        PqNotChecked::NoKeyGiven
    } else {
        let with_key = parsed.verify_pq(&any_id(golden_key()));
        assert_eq!(
            with_key,
            PqOutcome::NotChecked(PqNotChecked::BuildWithoutPqSupport)
        );
        assert!(with_key.fails(true));
        PqNotChecked::BuildWithoutPqSupport
    };
    let outcome = parsed.verify_pq(&PqVerifier::default());
    assert_eq!(outcome, PqOutcome::NotChecked(why));
    assert!(!outcome.is_verified());
}

/// A public key reads the same from PEM and raw, and anything else is
/// refused without quoting it.
#[test]
fn public_keys_are_read_strictly() {
    let key = golden_key();
    assert_eq!(key.alg(), PqAlg::MlDsa65);
    assert_eq!(key.fingerprint(), GOLDEN_FINGERPRINT);
    assert_eq!(PqPublicKey::from_file_bytes(key.raw()).unwrap(), key);
    let crlf = GOLDEN_KEY.replace('\n', "\r\n");
    assert_eq!(PqPublicKey::from_file_bytes(crlf.as_bytes()).unwrap(), key);
    for (alg, len) in [
        (PqAlg::MlDsa44, 1312),
        (PqAlg::MlDsa65, 1952),
        (PqAlg::MlDsa87, 2592),
    ] {
        assert_eq!(PqPublicKey::from_raw(&vec![7; len]).unwrap().alg(), alg);
        assert!(PqPublicKey::from_raw(&vec![7; len - 1]).is_err());
        assert!(PqPublicKey::from_raw(&vec![7; len + 1]).is_err());
    }
    let body = GOLDEN_KEY.lines().nth(1).unwrap();
    // The OID changed to ML-DSA-44's, and a block cut short.
    let wrong_oid = GOLDEN_KEY.replacen("AxID", "AxED", 1);
    let short = GOLDEN_KEY.replacen(&format!("{body}\n"), "", 1);
    // An RSA or EC key is a PEM public key too.
    let other = "-----BEGIN PUBLIC KEY-----\nMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAE\n-----END PUBLIC KEY-----\n";
    let private = "-----BEGIN PRIVATE KEY-----\nc2VjcmV0\n-----END PRIVATE KEY-----\n";
    let two = GOLDEN_KEY.repeat(2);
    for text in [&wrong_oid, &short, other, private, &two, "", "hello"] {
        let why = PqPublicKey::from_file_bytes(text.as_bytes()).unwrap_err();
        assert!(!why.contains("c2VjcmV0") && !why.contains(body), "{why}");
    }
    let why = PqPublicKey::from_file_bytes(private.as_bytes()).unwrap_err();
    assert!(why.contains("private key"), "{why}");
}

/// A manifest is checked with one key: ids are unique, and at most one key
/// has none.
#[test]
fn a_verifier_never_holds_two_keys_for_one_manifest() {
    let named = |id: &str| golden_key().with_id(id).unwrap();
    assert!(PqVerifier::new(vec![named("a"), named("b"), golden_key()], false).is_ok());
    assert!(PqVerifier::new(vec![named("a"), named("a")], false).is_err());
    assert!(PqVerifier::new(vec![golden_key(), golden_key()], false).is_err());
    for id in ["", "a b", "none", "other", &"k".repeat(65)] {
        assert!(golden_key().with_id(id).is_err(), "{id:?}");
    }
}

fn config(section: &str) -> Result<VtopConfig, String> {
    let yaml = format!(
        r#"
engine:
  name: vtop-engine
  state_store: "sqlite::memory:"
  work_dir: /tmp/work
batching: {{}}
compression: {{}}
sources:
  file:
    enabled: true
    paths: ["/data/*.log"]
upload:
  bucket: telemetry-data
security:
  manifest_signature:
{section}"#
    );
    let config = VtopConfig::from_yaml_str(&yaml).map_err(|e| e.to_string())?;
    config.validate().map_err(|e| e.to_string())?;
    Ok(config)
}

fn verify_key(file: &Path) -> String {
    format!(
        "    verify_keys:\n      - {{id: archive-2026, file: {}}}\n",
        file.display()
    )
}

/// The rules that need no file are checked at load.
#[test]
fn the_config_refuses_what_could_not_verify() {
    for (section, want) in [
        ("    require: true\n", "nothing could verify"),
        ("    requre: true\n", "requre"),
        ("    verify_keys: [{id: a}]\n", "file"),
        ("    verify_keys: [{id: a, file: ''}]\n", "empty file"),
        ("    verify_keys: [{id: none, file: x}]\n", "reserved"),
        (
            "    verify_keys: [{id: a, file: x}, {id: a, file: y}]\n",
            "more than once",
        ),
    ] {
        let why = config(section).unwrap_err();
        assert!(why.contains(want), "{section}: {why}");
    }
    // Absent and empty mean no verifier, and leave the MAC keys alone.
    let keyring = config("    verify_keys: []\n")
        .unwrap()
        .resolve_manifest_keyring()
        .unwrap();
    assert!(keyring.pq_verifier().is_none());
    assert!(!keyring.is_configured());
}

/// C1. A key file that cannot be used stops startup, naming the id and the
/// path: never fewer keys than configured, which would report a good
/// signature as a stranger's.
#[test]
fn an_unusable_verify_key_is_a_startup_error() {
    let dir = tempfile::tempdir().unwrap();
    let raw = golden_key().raw().to_vec();
    let write = |name: &str, bytes: &[u8]| {
        let path = dir.path().join(name);
        std::fs::write(&path, bytes).unwrap();
        path
    };
    for path in [
        dir.path().join("missing"),
        dir.path().to_path_buf(),
        write("empty", b""),
        write("short", &raw[1..]),
        write("text", b"not a key"),
        write("large", &vec![b'A'; 9000]),
        write("large-pem", GOLDEN_KEY.repeat(4).as_bytes()),
        write(
            "private",
            b"-----BEGIN PRIVATE KEY-----\nc2VjcmV0\n-----END PRIVATE KEY-----\n",
        ),
    ] {
        let why = config(&verify_key(&path))
            .unwrap()
            .resolve_manifest_keyring()
            .unwrap_err()
            .to_string();
        assert!(
            why.contains("\"archive-2026\"") && why.contains(path.to_str().unwrap()),
            "{why}"
        );
        assert!(!why.contains("c2VjcmV0"), "{why}");
    }
}

/// C2. The key is read once. Deleting the file afterwards changes nothing
/// for the running process.
#[test]
fn the_verify_key_is_held_in_memory() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("archive.pub");
    std::fs::write(&path, GOLDEN_KEY).unwrap();
    let keyring = config(&format!("{}    require: true\n", verify_key(&path)))
        .unwrap()
        .resolve_manifest_keyring()
        .unwrap();
    std::fs::remove_file(&path).unwrap();
    let verifier = keyring.pq_verifier().unwrap();
    assert!(verifier.require());
    assert_eq!(verifier.keys()[0].fingerprint(), GOLDEN_FINGERPRINT);
    assert!(!keyring.is_configured(), "no MAC key is configured");
    let outcome = parse(&golden()).verify_pq(verifier);
    assert_eq!(
        outcome.is_verified(),
        cfg!(feature = "pq-signatures"),
        "{outcome}"
    );
}

/// Everything that signs, or needs a signature to verify.
#[cfg(feature = "pq-signatures")]
mod with_the_feature {
    use super::*;
    use vtop_core::manifest::pq::PqSigningKey;

    fn unsigned() -> Value {
        let mut doc = golden();
        doc["manifest"]
            .as_object_mut()
            .unwrap()
            .remove("pq_signature");
        doc
    }

    fn signed(key: &PqSigningKey, id: &str) -> Value {
        let mut doc = unsigned();
        doc["manifest"]["pq_signature"] = key.sign(id, &doc).unwrap();
        reseal(doc)
    }

    /// The signature OpenSSL made verifies, by either way of naming the key.
    #[test]
    fn the_golden_signature_verifies() {
        for verifier in [any_id(golden_key()), with_id(GOLDEN_KEY_ID, golden_key())] {
            let outcome = parse(&golden()).verify_pq(&verifier);
            assert_eq!(
                outcome,
                PqOutcome::Verified {
                    alg: PqAlg::MlDsa65,
                    key_id: GOLDEN_KEY_ID.into(),
                    key_fp: GOLDEN_FINGERPRINT.into(),
                }
            );
            assert_eq!(
                outcome.to_string(),
                format!("VERIFIED (ML-DSA-65, key id archive-2026, key fp {GOLDEN_FINGERPRINT})")
            );
        }
        // However the document is laid out: the signature is over its
        // canonical form.
        let compact = serde_json::to_vec(&golden()).unwrap();
        assert_ne!(compact, GOLDEN);
        for bytes in [GOLDEN, &compact] {
            let parsed = ParsedManifest::from_slice(bytes).unwrap();
            assert!(parsed.verify_pq(&any_id(golden_key())).is_verified());
        }
    }

    /// U1. Every parameter set signs and verifies, with the sizes of FIPS
    /// 204's Table 2 and the shortest and longest key id.
    #[test]
    fn a_signature_round_trips_for_every_parameter_set() {
        use base64::Engine as _;
        for (alg, public_len, signature_len) in [
            (PqAlg::MlDsa44, 1312, 2420),
            (PqAlg::MlDsa65, 1952, 3309),
            (PqAlg::MlDsa87, 2592, 4627),
        ] {
            let key = PqSigningKey::generate(alg).unwrap();
            assert_eq!(key.public_key().raw().len(), public_len);
            for id in ["k", &"k".repeat(64)] {
                let doc = signed(&key, id);
                let sig = doc["manifest"]["pq_signature"]["sig"].as_str().unwrap();
                let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
                    .decode(sig)
                    .unwrap();
                assert_eq!(decoded.len(), signature_len);
                assert!(mac_ok(&doc));
                let outcome = parse(&doc).verify_pq(&with_id(id, key.public_key()));
                assert_eq!(
                    outcome,
                    PqOutcome::Verified {
                        alg,
                        key_id: id.into(),
                        key_fp: key.public_key().fingerprint(),
                    }
                );
            }
        }
        let key = PqSigningKey::generate(PqAlg::MlDsa44).unwrap();
        for id in ["", "none", "a b", &"k".repeat(65)] {
            assert!(key.sign(id, &unsigned()).is_err(), "{id:?}");
        }
    }

    /// U3. A changed field is an invalid signature even when whoever changed
    /// it holds the MAC key: the hash and the MAC are right again in every
    /// case here.
    #[test]
    fn a_change_to_any_field_is_an_invalid_signature() {
        type Change = fn(&mut Value);
        let changes: [(&str, Change); 9] = [
            ("object.checksum", |d| {
                let digest = d["object"]["checksum"].as_str().unwrap();
                let first = if digest.starts_with('0') { "1" } else { "0" };
                d["object"]["checksum"] = json!(format!("{first}{}", &digest[1..]));
            }),
            ("object.uri", |d| d["object"]["uri"] = json!("s3://a/b")),
            ("batch_id", |d| d["batch_id"] = json!("another-batch")),
            ("verification_plan", |d| {
                d["verification_plan"]["require_strong"] = json!(false);
            }),
            ("an unknown member", |d| {
                d["x_annotations"]["nested"][0]["a"] = json!(false);
            }),
            ("a new unknown member", |d| d["x_more"] = json!(1)),
            ("mac_key_id", |d| d["manifest"]["mac_key_id"] = json!("q4")),
            ("the MAC removed", |d| {
                d["manifest"].as_object_mut().unwrap().remove("mac");
            }),
            ("pq_signature.key_id", |d| {
                d["manifest"]["pq_signature"]["key_id"] = json!("archive-2027");
            }),
        ];
        for (what, change) in changes {
            let mut doc = golden();
            change(&mut doc);
            assert_ne!(doc, golden(), "{what} changed nothing");
            let parsed = parse(&reseal(doc));
            assert!(parsed.verify_self_hash().is_ok(), "{what}");
            assert_eq!(
                parsed.verify_pq(&any_id(golden_key())),
                PqOutcome::Invalid(PqInvalid::WrongSignature),
                "{what}"
            );
        }
        for (alg, want) in [
            ("ML-DSA-44", PqOutcome::Invalid(PqInvalid::BadLength)),
            (
                "ML-DSA-66",
                PqOutcome::Unsupported(PqUnsupported::UnknownAlgorithm("ML-DSA-66".into())),
            ),
        ] {
            let doc = reseal(set_signature(&golden(), "alg", json!(alg)));
            assert_eq!(parse(&doc).verify_pq(&any_id(golden_key())), want);
        }
    }

    /// Every bit of the signature counts, and its text has one spelling: a
    /// base64 string with unused bits set is not a second signature.
    #[test]
    fn a_changed_signature_is_invalid() {
        let doc = golden();
        let sig = doc["manifest"]["pq_signature"]["sig"].as_str().unwrap();
        for at in [0, sig.len() / 2, sig.len() - 1] {
            let mut changed = sig.as_bytes().to_vec();
            changed[at] = if changed[at] == b'A' { b'B' } else { b'A' };
            let changed = json!(String::from_utf8(changed).unwrap());
            assert_eq!(
                parse(&set_signature(&doc, "sig", changed)).verify_pq(&any_id(golden_key())),
                PqOutcome::Invalid(PqInvalid::WrongSignature),
                "character {at}"
            );
        }
        // 2420 bytes leave two unused bits in the last character.
        let key = PqSigningKey::generate(PqAlg::MlDsa44).unwrap();
        let doc = signed(&key, "k");
        let sig = doc["manifest"]["pq_signature"]["sig"].as_str().unwrap();
        const ALPHABET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
        let (head, last) = sig.split_at(sig.len() - 1);
        let index = ALPHABET
            .iter()
            .position(|c| *c == last.as_bytes()[0])
            .unwrap();
        assert_eq!(index % 4, 0);
        let respelt = format!("{head}{}", char::from(ALPHABET[index + 1]));
        assert_eq!(
            parse(&set_signature(&doc, "sig", json!(respelt))).verify_pq(&any_id(key.public_key())),
            PqOutcome::Invalid(PqInvalid::BadBase64)
        );
    }

    /// U5. The key id is signed: a signature made as `a` is not one by `b`,
    /// even with one key behind both ids.
    #[test]
    fn a_signature_does_not_move_to_another_key_id() {
        let key = PqSigningKey::generate(PqAlg::MlDsa65).unwrap();
        let doc = reseal(set_signature(&signed(&key, "a"), "key_id", json!("b")));
        for verifier in [any_id(key.public_key()), with_id("b", key.public_key())] {
            assert_eq!(
                parse(&doc).verify_pq(&verifier),
                PqOutcome::Invalid(PqInvalid::WrongSignature)
            );
        }
    }

    /// U6. The wrong key, a key of another parameter set, and no key by that
    /// id are three answers. A key is never tried because it might fit.
    #[test]
    fn the_wrong_key_is_told_from_a_missing_one() {
        let parsed = parse(&golden());
        let stranger = PqSigningKey::generate(PqAlg::MlDsa65).unwrap().public_key();
        assert_eq!(
            parsed.verify_pq(&with_id(GOLDEN_KEY_ID, stranger)),
            PqOutcome::Invalid(PqInvalid::WrongSignature)
        );
        let larger = PqSigningKey::generate(PqAlg::MlDsa87).unwrap().public_key();
        assert_eq!(
            parsed.verify_pq(&with_id(GOLDEN_KEY_ID, larger)),
            PqOutcome::Invalid(PqInvalid::AlgKeyMismatch {
                manifest: PqAlg::MlDsa65,
                key: PqAlg::MlDsa87,
            })
        );
        // The right key under another id.
        let outcome = parsed.verify_pq(&with_id("archive-2025", golden_key()));
        assert_eq!(
            outcome,
            PqOutcome::UnknownKey {
                key_id: GOLDEN_KEY_ID.into()
            }
        );
        assert_eq!(
            outcome.to_string(),
            "PRESENT, NOT VERIFIED (no key with id \"archive-2026\"; add it to verify_keys)"
        );
    }

    /// The same manifest checked twice gives the same answer.
    #[test]
    fn checking_changes_nothing() {
        let parsed = parse(&golden());
        let verifier = any_id(golden_key());
        assert_eq!(parsed.verify_pq(&verifier), parsed.verify_pq(&verifier));
    }
}
