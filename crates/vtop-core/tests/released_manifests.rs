//! #743: manifests and verification receipts that a RELEASED `vtopctl` wrote
//! verify under this build, from their stored bytes.
//!
//! Each directory `tests/fixtures/manifests/<tag>/` was written by that
//! release's published binary (`scripts/compat/regenerate-manifest-fixtures.sh`
//! says how, and its `PROVENANCE` names the asset and its SHA-256 in the
//! release's `SHA256SUMS`). Four runs of `process-once`, one input line each,
//! no compression, SHA-256 checksums:
//!
//! - `0.3-unsigned`, `0.3-signed`: `manifest.write_version: "0.3"`;
//! - `0.4-unsigned`, `0.4-signed`: `"0.4"` with verification receipts on, so
//!   each has a `<run>.receipt.json` beside it.
//!
//! The signed runs use the non-secret fixture key, `11` x 32. The files are
//! read as stored, never re-encoded: a reader that only verifies what it wrote
//! itself proves nothing about the format (`ddia-encoding-evolution` rule 4).

use std::path::{Path, PathBuf};

use vtop_core::checksum::sha256_bytes;
use vtop_core::manifest::{
    ManifestKeyring, ManifestMacKey, ParsedManifest, ParsedReceipt, RECEIPT_VERSION,
};

const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/manifests");

/// The releases whose manifests are fixtures. A fixture deleted without a
/// decision fails here, so the coverage cannot shrink unnoticed.
const FLOOR: &[&str] = &["v0.11.2"];

/// The runs every release directory holds.
const RUNS: &[&str] = &["0.3-unsigned", "0.3-signed", "0.4-unsigned", "0.4-signed"];

fn key(byte: &str) -> ManifestMacKey {
    ManifestMacKey::from_hex(&byte.repeat(32)).unwrap()
}

/// Every `v*` directory with a PROVENANCE: a release's output.
fn release_dirs() -> Vec<(String, PathBuf)> {
    let mut found: Vec<(String, PathBuf)> = std::fs::read_dir(FIXTURES)
        .expect("the manifest fixtures")
        .map(|entry| entry.unwrap())
        .filter(|entry| entry.path().is_dir())
        .map(|entry| (entry.file_name().into_string().unwrap(), entry.path()))
        .filter(|(name, _)| name.starts_with('v'))
        .collect();
    found.sort();
    for tag in FLOOR {
        assert!(
            found.iter().any(|(t, _)| t == tag),
            "no manifest fixture for {tag}: a release's manifests stay covered until a decision \
             retires them (found {:?})",
            found.iter().map(|(t, _)| t).collect::<Vec<_>>()
        );
    }
    for (tag, dir) in &found {
        assert!(
            dir.join("PROVENANCE").is_file(),
            "{tag}: no PROVENANCE, so nothing says which released binary wrote it"
        );
    }
    found
}

fn read(dir: &Path, name: &str, tag: &str) -> Vec<u8> {
    std::fs::read(dir.join(name)).unwrap_or_else(|e| panic!("{tag}: {name}: {e}"))
}

#[test]
fn every_released_manifest_verifies_from_its_stored_bytes() {
    for (tag, dir) in release_dirs() {
        for run in RUNS {
            let label = format!("{tag} {run}");
            let version = run.split('-').next().unwrap();
            let signed = run.ends_with("-signed");
            let bytes = read(&dir, &format!("{run}.manifest.json"), &tag);

            let parsed = ParsedManifest::from_slice(&bytes).unwrap_or_else(|e| {
                panic!("{label}: this build parses the release's manifest: {e}")
            });
            let fields = parsed.fields();
            assert_eq!(
                fields.version, version,
                "{label}: the version it was told to write"
            );
            assert_eq!(fields.protocol, "VTOP", "{label}");

            // The object is the input line, uncompressed (PROVENANCE `input`).
            let input = format!("released {run} manifest fixture\n");
            assert_eq!(fields.object.checksum_algorithm, "sha256", "{label}");
            assert_eq!(
                fields.object.checksum,
                sha256_bytes(input.as_bytes()),
                "{label}: the object's checksum is the input's"
            );
            assert_eq!(
                fields.object.size_bytes,
                input.len() as u64,
                "{label}: the object's size"
            );
            assert_eq!(
                fields.verification_plan.is_some(),
                version == "0.4",
                "{label}: a 0.4 manifest records its verification plan, a 0.3 one does not"
            );

            if signed {
                assert!(fields.manifest.mac.is_some(), "{label}: a MAC");
                parsed
                    .authenticate(&ManifestKeyring::single(key("11")))
                    .into_result()
                    .unwrap_or_else(|e| panic!("{label}: the self-hash and MAC verify: {e}"));
                assert!(
                    !parsed
                        .authenticate(&ManifestKeyring::single(key("22")))
                        .is_ok(),
                    "{label}: another key must not authenticate it"
                );
            } else {
                assert!(fields.manifest.mac.is_none(), "{label}: no MAC");
                parsed
                    .authenticate(&ManifestKeyring::default())
                    .into_result()
                    .unwrap_or_else(|e| panic!("{label}: the self-hash verifies: {e}"));
            }
        }
    }
}

/// An edit to a stored manifest fails: the verification above is a real
/// check of these bytes, not a reader that accepts anything.
#[test]
fn an_edited_released_manifest_fails_verification() {
    for (tag, dir) in release_dirs() {
        for run in RUNS {
            let label = format!("{tag} {run}");
            let text =
                String::from_utf8(read(&dir, &format!("{run}.manifest.json"), &tag)).unwrap();
            let edited = text.replacen("\"record_count\": 1", "\"record_count\": 2", 1);
            assert_ne!(edited, text, "{label}: the manifest records one record");
            let keyring = if run.ends_with("-signed") {
                ManifestKeyring::single(key("11"))
            } else {
                ManifestKeyring::default()
            };
            let outcome = ParsedManifest::from_slice(edited.as_bytes())
                .map(|parsed| parsed.authenticate(&keyring).is_ok());
            assert!(
                !matches!(outcome, Ok(true)),
                "{label}: an edited record_count still verifies"
            );
        }
    }
}

#[test]
fn every_released_receipt_verifies_and_binds_its_manifest() {
    for (tag, dir) in release_dirs() {
        for run in RUNS.iter().filter(|run| run.starts_with("0.4-")) {
            let label = format!("{tag} {run}");
            let signed = run.ends_with("-signed");
            let keyring = if signed {
                ManifestKeyring::single(key("11"))
            } else {
                ManifestKeyring::default()
            };
            let receipt =
                ParsedReceipt::from_slice(&read(&dir, &format!("{run}.receipt.json"), &tag))
                    .unwrap_or_else(|e| {
                        panic!("{label}: this build parses the release's receipt: {e}")
                    });
            receipt
                .authenticate(&keyring)
                .into_result()
                .unwrap_or_else(|e| panic!("{label}: the receipt verifies: {e}"));
            if signed {
                assert!(
                    !receipt
                        .authenticate(&ManifestKeyring::single(key("22")))
                        .is_ok(),
                    "{label}: another key must not authenticate the receipt"
                );
            }
            assert_eq!(receipt.fields().receipt_version, RECEIPT_VERSION, "{label}");

            // It names the manifest of the same run and binds its self-hash.
            let manifest =
                ParsedManifest::from_slice(&read(&dir, &format!("{run}.manifest.json"), &tag))
                    .unwrap();
            assert_eq!(
                receipt.fields().manifest.sha256,
                manifest.fields().manifest.sha256,
                "{label}: the receipt binds its manifest's self-hash"
            );
            assert_eq!(
                receipt.fields().batch_id,
                manifest.fields().batch_id,
                "{label}"
            );
            assert_eq!(
                receipt.fields().object.checksum,
                manifest.fields().object.checksum,
                "{label}: the receipt and the manifest name one object"
            );
        }
        // A 0.3 run wrote no receipt (receipts were off).
        for run in RUNS.iter().filter(|run| run.starts_with("0.3-")) {
            assert!(
                !dir.join(format!("{run}.receipt.json")).exists(),
                "{tag} {run}: no receipt was asked for"
            );
        }
    }
}
