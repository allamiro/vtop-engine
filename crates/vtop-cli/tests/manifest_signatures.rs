//! ML-DSA manifest signatures on every surface that reads one: `vtopctl
//! verify-signature`, `vtopctl verify-manifest`, the scrub, and recovery,
//! which must not look.
//!
//! The file the commands read is the committed fixture, made and signed
//! without this code (`scripts/compat/pq_manifest_oracle.py`). Nothing writes
//! a signature into an archive yet, so the scrub and recovery tests put one
//! into a manifest the engine wrote.

use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;

use serde_json::{json, Value};
use vtop_cli::scrub::{self, ScrubOptions, ScrubReport, ScrubResult};
use vtop_cli::testkit::file_config;
use vtop_cli::Engine;
use vtop_core::config::{PqVerifyKeyConfig, StreamsConfig, VtopConfig};
use vtop_core::manifest::pq::{PqAlg, PqSigningKey};
use vtop_core::state_machine::BatchState;
use vtop_core::types::SourceType;
use vtop_state::{BatchPatch, BatchRecord, VerificationClass};
use vtop_upload::{MockBackend, UploadBackend};

const GOLDEN: &str = include_str!("../../vtop-core/tests/fixtures/manifests/pq-0.4-ml-dsa-65.json");
const GOLDEN_KEY: &str =
    include_str!("../../vtop-core/tests/fixtures/manifests/pq-0.4-ml-dsa-65.pub");
const GOLDEN_OBJECT: &[u8] = b"signed release B 0.4 manifest fixture\n";
/// The fixture's MAC key, and the one every archive here is written with.
const MAC_KEY: [u8; 32] = [0x11; 32];

fn golden() -> Value {
    serde_json::from_str(GOLDEN).unwrap()
}

/// Recompute the self-hash and the MAC: what someone who holds the MAC key
/// can do after changing a manifest, and what a signing writer will do.
fn reseal(doc: &mut Value) {
    doc["manifest"]["sha256"] = json!("");
    doc["manifest"]["mac"] = json!("");
    let auth = serde_json::to_vec(doc).unwrap();
    doc["manifest"]["sha256"] = json!(vtop_core::checksum::sha256_bytes(&auth));
    doc["manifest"]["mac"] = json!(blake3::keyed_hash(&MAC_KEY, &auth).to_hex().to_string());
}

fn write(dir: &Path, name: &str, bytes: impl AsRef<[u8]>) -> PathBuf {
    let path = dir.join(name);
    std::fs::write(&path, bytes).unwrap();
    path
}

struct Ran {
    code: i32,
    out: String,
    err: String,
}

fn vtopctl(args: &[&str]) -> Ran {
    vtopctl_reading(args, Stdio::null())
}

fn vtopctl_reading(args: &[&str], stdin: Stdio) -> Ran {
    let out = Command::new(env!("CARGO_BIN_EXE_vtopctl"))
        .args(args)
        .env("VTOP_TEST_FIXTURE_MAC", "11".repeat(32))
        .env_remove("VTOP_LOG_FORMAT")
        .env_remove("RUST_LOG")
        .stdin(stdin)
        .output()
        .expect("spawn vtopctl");
    Ran {
        code: out.status.code().expect("an exit status"),
        out: String::from_utf8_lossy(&out.stdout).into_owned(),
        err: String::from_utf8_lossy(&out.stderr).into_owned(),
    }
}

/// V1. The third-party path, with a manifest file and a public key and
/// nothing else: "wrong" is 2, "could not verify" is 3, "no answer" is 1, and
/// only a verified signature is 0.
#[test]
fn verify_signature_has_an_exit_status_for_every_kind_of_answer() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let key = write(dir, "archive.pub", GOLDEN_KEY);
    let check = |doc: &Value| {
        let file = write(dir, "manifest.json", serde_json::to_vec(doc).unwrap());
        let args = ["verify-signature", file.to_str().unwrap(), "--public-key"];
        let text = vtopctl(&[&args[..], &[key.to_str().unwrap()]].concat());
        let json = vtopctl(&[&args[..], &[key.to_str().unwrap(), "--json"]].concat());
        assert_eq!(text.code, json.code);
        let report: Value = serde_json::from_str(&json.out).expect("one JSON document");
        assert!(
            text.out.contains("self-hash and MAC are not checked here"),
            "{}",
            text.out
        );
        (text.code, text.out, report)
    };

    let (code, out, report) = check(&golden());
    assert_eq!(code, 0, "{out}");
    assert!(
        out.contains(": VERIFIED (ML-DSA-65, key id archive-2026, key fp a642d8d326a40be1)"),
        "{out}"
    );
    assert_eq!(report["verified"], true);
    assert_eq!(report["outcome"], "verified");
    assert_eq!(report["alg"], "ML-DSA-65");
    assert_eq!(report["key_id"], "archive-2026");
    assert_eq!(report["key_fp"], "a642d8d326a40be1");

    let changed = |edit: fn(&mut Value)| {
        let mut doc = golden();
        edit(&mut doc);
        doc
    };
    for (doc, code, outcome, said) in [
        (
            changed(|d| d["object"]["size_bytes"] = json!(39)),
            2,
            "invalid",
            "INVALID (the signature does not match this manifest and key)",
        ),
        (
            changed(|d| d["manifest"]["pq_signature"] = json!("x")),
            2,
            "invalid",
            "INVALID (pq_signature is malformed",
        ),
        (
            changed(|d| {
                d["manifest"]
                    .as_object_mut()
                    .unwrap()
                    .remove("pq_signature");
            }),
            3,
            "absent",
            "ABSENT (the manifest carries no signature)",
        ),
        (
            changed(|d| d["manifest"]["pq_signature"]["alg"] = json!("ML-DSA-99")),
            3,
            "unsupported",
            "PRESENT, NOT VERIFIED (algorithm \"ML-DSA-99\" is newer than this build)",
        ),
        (
            changed(|d| d["manifest"]["pq_signature"]["v"] = json!(2)),
            3,
            "unsupported",
            "PRESENT, NOT VERIFIED (signature format is newer than this build)",
        ),
    ] {
        let (got, out, report) = check(&doc);
        assert_eq!(got, code, "{out}");
        assert!(out.contains(said), "{out}");
        assert_eq!(report["outcome"], outcome, "{report:#}");
        assert_eq!(report["verified"], false, "{report:#}");
        assert_eq!(report["key_fp"], Value::Null, "{report:#}");
    }

    // Standard input.
    let piped = std::fs::File::open(write(dir, "golden.json", GOLDEN)).unwrap();
    let key = key.to_str().unwrap();
    let ran = vtopctl_reading(
        &["verify-signature", "-", "--public-key", key],
        piped.into(),
    );
    assert_eq!(ran.code, 0, "{}{}", ran.out, ran.err);

    // No answer at all, a mistyped command line included: clap's own status
    // for that is 2, which here would read as a forgery.
    let missing = dir.join("missing.json");
    let missing = missing.to_str().unwrap();
    let good = dir.join("golden.json");
    let good = good.to_str().unwrap();
    let not_json = write(dir, "text", "text");
    for args in [
        vec!["verify-signature", missing, "--public-key", key],
        vec!["verify-signature", good, "--public-key", missing],
        vec!["verify-signature", good, "--public-key", good],
        vec![
            "verify-signature",
            not_json.to_str().unwrap(),
            "--public-key",
            key,
        ],
        vec!["verify-signature", good],
        vec!["verify-signature", good, "--public-key", key, "--no-such"],
    ] {
        let ran = vtopctl(&args);
        assert_eq!(ran.code, 1, "{args:?}: {}{}", ran.out, ran.err);
        assert!(!ran.err.is_empty(), "{args:?} says why");
        assert!(!ran.out.contains("VERIFIED"), "{args:?}: {}", ran.out);
    }
    assert_eq!(vtopctl(&["verify-signature", "--help"]).code, 0);
    // The flags `verify-manifest` gained left its description alone.
    let help = vtopctl(&["verify-manifest", "--help"]).out;
    assert!(
        help.starts_with("Verify a manifest object in storage"),
        "{help}"
    );
    // Every other command keeps clap's.
    assert_eq!(vtopctl(&["verify-manifest", "--no-such"]).code, 2);
}

/// A localfs archive holding the fixture and its object, and the config that
/// reads it.
fn golden_archive(dir: &Path, doc: &Value, signature: Value) -> PathBuf {
    let store = dir.join("store");
    let place = |uri: &Value, bytes: &[u8]| {
        let path = store.join(uri.as_str().unwrap().strip_prefix("s3://").unwrap());
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    };
    place(&doc["object"]["uri"], GOLDEN_OBJECT);
    place(
        &doc["manifest"]["uri"],
        &serde_json::to_vec_pretty(doc).unwrap(),
    );
    let mut cfg = file_config(
        dir.join("work").to_str().unwrap(),
        &format!("sqlite://{}", dir.join("state.db").display()),
        vec![dir.join("none.log").to_string_lossy().into_owned()],
        "localfs",
    );
    cfg.upload.local_path = Some(store.to_string_lossy().into_owned());
    cfg.manifest_mac_key_env = Some("VTOP_TEST_FIXTURE_MAC".into());
    cfg.security.manifest_signature = serde_json::from_value(signature).unwrap();
    write(dir, "config.yaml", serde_yaml::to_string(&cfg).unwrap())
}

/// V2. `verify-manifest` says which of the outcomes it found on its own line,
/// and fails on an invalid signature always and on anything unverified when
/// one is required. The MAC is right in every case.
#[test]
fn verify_manifest_reports_the_signature_and_fails_when_it_must() {
    let run = |doc: &Value, signature: Value, flags: &[&str]| {
        let dir = tempfile::tempdir().unwrap();
        let key = write(dir.path(), "archive.pub", GOLDEN_KEY);
        let config = golden_archive(dir.path(), doc, signature);
        let mut args = vec![
            "verify-manifest",
            "--config",
            config.to_str().unwrap(),
            "--manifest",
            doc["manifest"]["uri"].as_str().unwrap(),
        ];
        args.extend(flags.iter().map(|flag| match *flag {
            "KEY" => key.to_str().unwrap(),
            flag => flag,
        }));
        let text = vtopctl(&args);
        assert!(
            text.out.contains("authentication  : OK (keyed BLAKE3)"),
            "{}{}",
            text.out,
            text.err
        );
        args.push("--json");
        let json = vtopctl(&args);
        assert_eq!(text.code, json.code);
        let report: Value = serde_json::from_str(&json.out).expect("one JSON document");
        assert_eq!(report["passed"], text.code == 0, "{report:#}");
        let line = text
            .out
            .lines()
            .find_map(|l| l.strip_prefix("pq-signature    : "))
            .unwrap_or_else(|| panic!("no signature line: {}", text.out))
            .to_owned();
        (text.code, line, report["pq_signature"].clone())
    };
    let none = || json!({});
    let verified = "VERIFIED (ML-DSA-65, key id archive-2026, key fp a642d8d326a40be1)";
    let unchecked = "PRESENT, NOT VERIFIED (no public key given)";

    // As before this change, but for the line.
    let (code, line, report) = run(&golden(), none(), &[]);
    assert_eq!((code, line.as_str()), (0, unchecked));
    assert_eq!(report["outcome"], "not_checked");
    assert_eq!(report["verified"], false);

    let (code, line, _) = run(&golden(), none(), &["--require-pq-signature"]);
    assert_ne!(code, 0);
    assert_eq!(
        line,
        format!("FAILED: a verified signature is required; {unchecked}")
    );

    for flags in [
        &["--pq-public-key", "KEY"][..],
        &["--pq-public-key", "KEY", "--require-pq-signature"][..],
    ] {
        let (code, line, report) = run(&golden(), none(), flags);
        assert_eq!((code, line.as_str()), (0, verified));
        assert_eq!(report["verified"], true);
        assert_eq!(report["key_fp"], "a642d8d326a40be1");
    }

    // Changed by someone who holds the MAC key: only the signature shows it.
    let mut forged = golden();
    forged["record_count"] = json!(forged["record_count"].as_u64().unwrap() + 1);
    reseal(&mut forged);
    let (code, line, report) = run(&forged, none(), &["--pq-public-key", "KEY"]);
    assert_ne!(code, 0);
    assert_eq!(
        line,
        "INVALID (the signature does not match this manifest and key)"
    );
    assert_eq!(report["outcome"], "invalid");

    // The same someone takes the signature off: nothing to find unless one
    // is required.
    let mut stripped = golden();
    stripped["manifest"]
        .as_object_mut()
        .unwrap()
        .remove("pq_signature");
    reseal(&mut stripped);
    let key = ["--pq-public-key", "KEY"];
    let (code, line, _) = run(&stripped, none(), &key);
    assert_eq!(
        (code, line.as_str()),
        (0, "ABSENT (the manifest carries no signature)")
    );
    let (code, line, report) = run(
        &stripped,
        none(),
        &["--pq-public-key", "KEY", "--require-pq-signature"],
    );
    assert_ne!(code, 0);
    assert!(line.starts_with("FAILED: "), "{line}");
    assert_eq!(report["outcome"], "absent");
}

/// The keys and `require` of the config apply to `verify-manifest` with no
/// flag, and a config whose key file is gone does not start.
#[test]
fn verify_manifest_uses_the_configured_keys() {
    let dir = tempfile::tempdir().unwrap();
    let key = write(dir.path(), "archive.pub", GOLDEN_KEY);
    let section = json!({
        "verify_keys": [{"id": "archive-2026", "file": key.to_str().unwrap()}],
        "require": true,
    });
    let config = golden_archive(dir.path(), &golden(), section);
    let uri = golden()["manifest"]["uri"].as_str().unwrap().to_owned();
    let args = [
        "verify-manifest",
        "--config",
        config.to_str().unwrap(),
        "--manifest",
        &uri,
    ];
    let ran = vtopctl(&args);
    assert_eq!(ran.code, 0, "{}{}", ran.out, ran.err);
    assert!(
        ran.out.contains("pq-signature    : VERIFIED"),
        "{}",
        ran.out
    );

    std::fs::remove_file(&key).unwrap();
    let ran = vtopctl(&args);
    assert_ne!(ran.code, 0);
    assert!(
        ran.err.contains("archive-2026") && ran.err.contains(key.to_str().unwrap()),
        "{}",
        ran.err
    );
}

/// One batch the engine archived, whose manifest a test then replaced.
struct Archive {
    dir: tempfile::TempDir,
    mock: Arc<MockBackend>,
    key: PqSigningKey,
    engine: Engine,
    row: BatchRecord,
}

impl Archive {
    /// Archive one file with a MAC, a verify key and `require`.
    async fn new(require: bool) -> Self {
        // One value, set before anything reads it and never removed.
        std::env::set_var("VTOP_TEST_PQ_ARCHIVE_MAC", "11".repeat(32));
        let dir = tempfile::tempdir().unwrap();
        let key = PqSigningKey::generate(PqAlg::MlDsa44).unwrap();
        write(dir.path(), "a.log", "one\ntwo\n");
        write(dir.path(), "archive.pub", key.public_key().raw());
        let mock = Arc::new(MockBackend::new());
        let mut engine = engine(config(dir.path(), "state", require), &mock).await;
        // The engine reads back what it writes, holding a verifier that
        // requires a signature its manifest does not have: it commits.
        let outcomes = engine.process_once(SourceType::File).await.unwrap();
        assert_eq!(outcomes.len(), 1, "{outcomes:?}");
        assert!(outcomes[0].committed, "{outcomes:?}");
        let row = engine
            .store
            .get_batch(&outcomes[0].batch_id)
            .await
            .unwrap()
            .unwrap();
        Self {
            dir,
            mock,
            key,
            engine,
            row,
        }
    }

    /// Put `edit`ed bytes in the manifest's place, as if the engine had
    /// written them, and return the ledger row that names them.
    async fn rewrite(&self, edit: impl FnOnce(&PqSigningKey, &mut Value)) -> BatchRecord {
        let uri = self.row.manifest_uri.as_deref().unwrap();
        let version = self.row.manifest_version_id.as_deref().unwrap();
        let bytes = self
            .mock
            .get_manifest_pinned(uri, version, 1 << 20)
            .await
            .unwrap();
        let mut doc: Value = serde_json::from_slice(&bytes).unwrap();
        edit(&self.key, &mut doc);
        let staged = write(
            self.dir.path(),
            "staged.json",
            serde_json::to_vec(&doc).unwrap(),
        );
        let stored = self.mock.put_manifest(&staged, uri, None).await.unwrap();
        let mut row = self.row.clone();
        row.manifest_version_id = stored.version_id;
        row.manifest_sha256 = Some(doc["manifest"]["sha256"].as_str().unwrap().into());
        row
    }

    async fn scrub(&self, row: BatchRecord) -> ScrubReport {
        let rows = scrub::committed_rows(vec![row], Vec::new());
        self.engine
            .scrub(rows, &ScrubOptions::default())
            .await
            .unwrap()
    }
}

fn config(dir: &Path, state: &str, require: bool) -> VtopConfig {
    let mut cfg = file_config(
        dir.join("work").to_str().unwrap(),
        &format!("sqlite://{}", dir.join(format!("{state}.db")).display()),
        vec![dir.join("a.log").to_string_lossy().into_owned()],
        "mock",
    );
    cfg.manifest_mac_key_env = Some("VTOP_TEST_PQ_ARCHIVE_MAC".into());
    cfg.security.manifest_signature.require = require;
    cfg.security.manifest_signature.verify_keys = vec![PqVerifyKeyConfig {
        id: "archive".into(),
        file: dir.join("archive.pub").to_string_lossy().into_owned(),
    }];
    cfg
}

async fn engine(cfg: VtopConfig, mock: &Arc<MockBackend>) -> Engine {
    let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
        .await
        .unwrap();
    engine.backend = mock.clone();
    engine
}

fn sign_as(key: &PqSigningKey, id: &str, doc: &mut Value) {
    doc["manifest"]["pq_signature"] = key.sign(id, doc).unwrap();
}

type Edit = fn(&PqSigningKey, &mut Value);
/// Each state a signature can be in, with a right self-hash and MAC, and its
/// outcome's name.
const STATES: [(&str, Edit); 6] = [
    ("verified", |key, doc| {
        sign_as(key, "archive", doc);
        reseal(doc);
    }),
    ("absent", |_, doc| reseal(doc)),
    ("unknown_key", |key, doc| {
        sign_as(key, "another", doc);
        reseal(doc);
    }),
    ("unsupported", |key, doc| {
        sign_as(key, "archive", doc);
        doc["manifest"]["pq_signature"]["alg"] = json!("ML-DSA-99");
        reseal(doc);
    }),
    // Signed, then changed.
    ("invalid", |key, doc| {
        sign_as(key, "archive", doc);
        doc["record_count"] = json!(1);
        reseal(doc);
    }),
    ("invalid", |_, doc| {
        doc["manifest"]["pq_signature"] = json!(["not", "a", "signature"]);
        reseal(doc);
    }),
];

/// V3. The scrub fails an invalid signature always, and everything it could
/// not verify when `require` is set; it says which, and counts each.
#[tokio::test]
async fn the_scrub_checks_the_signature() {
    for require in [false, true] {
        let archive = Archive::new(require).await;
        for (outcome, edit) in STATES {
            let row = archive.rewrite(edit).await;
            let report = archive.scrub(row).await;
            let fails = outcome == "invalid" || (require && outcome != "verified");
            assert_eq!(report.passed, !fails, "{outcome}, {require}: {report:#?}");
            let want = if fails {
                ScrubResult::Unauthenticated
            } else {
                ScrubResult::Ok
            };
            assert_eq!(report.results[want.as_str()], 1, "{outcome}: {report:#?}");
            if fails {
                let detail = &report.findings[0].detail;
                assert!(detail.contains("ML-DSA signature"), "{detail}");
            }
            for (name, n) in &report.pq_signatures {
                assert_eq!(*n, u64::from(*name == outcome), "{name}: {report:#?}");
            }
            let line = report
                .lines()
                .into_iter()
                .find(|l| l.starts_with("ML-DSA signatures: "))
                .expect("the counts are printed");
            assert!(line.contains(&format!("{outcome}=1")), "{line}");
        }
    }
}

/// A scrub with no verify key does what it did before: it neither checks a
/// signature nor says anything about one.
#[tokio::test]
async fn a_scrub_without_a_verify_key_does_not_look() {
    let archive = Archive::new(false).await;
    let row = archive.rewrite(STATES[5].1).await;
    let mut cfg = config(archive.dir.path(), "state-b", false);
    cfg.security.manifest_signature = Default::default();
    let engine = engine(cfg, &archive.mock).await;
    let rows = scrub::committed_rows(vec![row], Vec::new());
    let report = engine.scrub(rows, &ScrubOptions::default()).await.unwrap();
    assert!(report.passed, "{report:#?}");
    assert!(report.pq_signatures.is_empty());
    assert!(!report.lines().iter().any(|l| l.contains("ML-DSA")));
}

/// V4. Recovery never consults the signature: a batch found VERIFIED after a
/// crash commits whatever state its signature is in, with `require` set. The
/// self-hash and the MAC keep deciding, which the last case shows.
#[tokio::test]
async fn recovery_does_not_look_at_the_signature() {
    let archive = Archive::new(true).await;
    let mut cases: Vec<(&str, Edit, bool)> = STATES
        .iter()
        .map(|(outcome, edit)| (*outcome, *edit, true))
        .collect();
    cases.push((
        "a wrong MAC",
        |key, doc| {
            sign_as(key, "archive", doc);
            reseal(doc);
            doc["manifest"]["mac"] = json!("00".repeat(32));
        },
        false,
    ));
    for (at, (what, edit, commits)) in cases.into_iter().enumerate() {
        let row = archive.rewrite(edit).await;
        let cfg = config(archive.dir.path(), &format!("crashed-{at}"), true);
        let mut restarted = engine(cfg, &archive.mock).await;
        found_verified(&restarted, &row).await;
        let summary = restarted.recover().await.unwrap();
        let after = restarted
            .store
            .get_batch(&row.batch_id)
            .await
            .unwrap()
            .unwrap()
            .state;
        assert_eq!(
            summary.committed,
            usize::from(commits),
            "{what}: {summary:?}"
        );
        assert_eq!(after == BatchState::SourceCommitted, commits, "{what}");
    }
}

/// Leave `row` VERIFIED and not committed in `engine`'s ledger, as a crash
/// between the two does.
async fn found_verified(engine: &Engine, row: &BatchRecord) {
    let mut found = row.clone();
    found.state = BatchState::Batching;
    found.verification_class = None;
    found.owner = None;
    found.lease_expires_at = None;
    engine.store.save_batch_state(&found).await.unwrap();
    for state in [
        BatchState::Sealed,
        BatchState::Compressed,
        BatchState::Checksummed,
        BatchState::ObjectUploaded,
        BatchState::ManifestUploaded,
    ] {
        engine
            .store
            .update_batch_state(&row.batch_id, state, &BatchPatch::default())
            .await
            .unwrap();
    }
    engine
        .store
        .mark_verified(&row.batch_id, VerificationClass::Strong)
        .await
        .unwrap();
}
