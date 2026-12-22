//! Fuzz manifest deserialization: a manifest is read back from an object store
//! as JSON during verification and replay, so its parser sees bytes that a
//! tampering or corrupting party may control. Every reader goes through
//! `ParsedManifest::from_slice`, which checks `protocol` and `version` first and
//! then, for a 0.4 document, parses it strictly (no duplicate keys, integer
//! numbers only) and canonicalizes it (#671). Parsing arbitrary bytes must
//! return `Err`, never panic, and neither may the self-hash and MAC checks that
//! run on anything that parses, with one key or with a keyring that picks the
//! key by the manifest's `mac_key_id` (#685). The legacy decode-and-re-encode helpers are
//! still exercised on anything that decodes into a `VtopManifest`. The same bytes go
//! through the verification receipt parser (#671 release B), which shares the strict
//! 0.4 parser and canonical form and is read from the same store.
//! The ML-DSA signature a manifest may carry is read, bounded, decoded and checked
//! with a fixed key: it is the part a party without any key can fill in freely.
#![no_main]

use libfuzzer_sys::fuzz_target;
use vtop_core::manifest::{ParsedManifest, PqPublicKey, PqVerifier, VtopManifest};

/// The key `v04-pq-ml-dsa-65.seed` is signed with.
const PQ_PUBLIC_KEY: &str =
    include_str!("../../crates/vtop-core/tests/fixtures/manifests/pq-0.4-ml-dsa-65.pub");

fuzz_target!(|data: &[u8]| {
    // Read on a newer-version claim, before anything is authenticated.
    let _ = vtop_core::manifest::claimed_binding(data);
    if let Ok(receipt) = vtop_core::manifest::ParsedReceipt::from_slice(data) {
        let _ = receipt.verify_self_hash();
        let _ = receipt
            .authenticate(&vtop_core::manifest::ManifestKeyring::default())
            .result
            .map_err(|e| e.to_string());
        let key = vtop_core::manifest::ManifestMacKey::from_hex(&"11".repeat(32)).unwrap();
        // A hostile `receipt.mac_key_id` goes through the lookup and the
        // messages that quote it.
        let _ = receipt
            .authenticate(&vtop_core::manifest::ManifestKeyring::single(key))
            .result
            .map_err(|e| e.to_string());
    }
    if let Ok(stored) = ParsedManifest::from_slice(data) {
        let _ = stored.verify_self_hash();
        let _ = stored.verify_authentication(None);
        let key = vtop_core::manifest::ManifestMacKey::from_hex(&"11".repeat(32)).unwrap();
        let _ = stored.verify_authentication(Some(&key));
        // A keyring (#685): the manifest's `mac_key_id` picks the key, so
        // a hostile id (any string, any length) goes through the lookup and
        // the messages that quote it.
        let keyring = vtop_core::manifest::ManifestKeyring::new(
            "q4",
            vec![
                vtop_core::manifest::KeyringKey {
                    id: "q3".into(),
                    key: key.clone(),
                    source: vtop_core::manifest::KeySourceKind::Env,
                    legacy: true,
                },
                vtop_core::manifest::KeyringKey {
                    id: "q4".into(),
                    key: vtop_core::manifest::ManifestMacKey::from_hex(&"22".repeat(32)).unwrap(),
                    source: vtop_core::manifest::KeySourceKind::File,
                    legacy: false,
                },
            ],
            vec!["q1".into()],
        )
        .unwrap();
        let _ = stored
            .authenticate(&keyring)
            .result
            .map_err(|e| e.to_string());
        // With no key, with one for whatever the manifest names, and with one
        // that must be named. A fuzzer cannot make a signature, so nothing but
        // the seed's own document verifies.
        let _ = stored.pq_field().named_alg();
        let _ = stored.pq_field().named_key_id();
        let key = PqPublicKey::from_pem(PQ_PUBLIC_KEY).unwrap();
        for keys in [
            vec![],
            vec![key.clone()],
            vec![key.with_id("archive-2026").unwrap()],
        ] {
            let _ = stored
                .verify_pq(&PqVerifier::new(keys, true).unwrap())
                .to_string();
        }
    }
    if let Ok(manifest) = serde_json::from_slice::<VtopManifest>(data) {
        // A parsed-but-hostile manifest still flows through these on the verify
        // and replay paths; none may panic on it.
        let _ = manifest.self_hash();
        let _ = manifest.verify_self_hash();
        let _ = manifest.to_json_bytes();
    }
});
