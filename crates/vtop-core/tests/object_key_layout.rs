//! #743: the object key layout is a format. An archive is found by its keys
//! and a replay finds the object an earlier attempt left by its name, so a key
//! this build derives must be the key a release derived for the same batch.
//!
//! Two sources of truth, neither of them this code:
//!
//! - the keys a RELEASED `vtopctl` recorded in the manifests of
//!   `tests/fixtures/manifests` (a file source each);
//! - `tests/fixtures/object-keys/keys.json`, computed for every source type
//!   by `scripts/compat/object_keys.py`, which calls nothing of the engine
//!   (the README beside it says how).

use std::path::PathBuf;

use chrono::{DateTime, NaiveDateTime, Utc};
use serde::Deserialize;
use vtop_core::batch::{build_batch_id, build_object_name};
use vtop_core::manifest::{ParsedManifest, VtopManifest};
use vtop_core::partitioning::{
    manifest_uri, object_uri, receipt_uri, resolve_template, PartitionContext,
};
use vtop_core::types::{CompressionType, ProgressMarker, TelemetryFormat};

fn fixtures() -> PathBuf {
    PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures"))
}

#[derive(Deserialize)]
struct Keys {
    resolved_prefix: String,
    object: String,
    manifest: String,
    receipt: String,
}

#[derive(Deserialize)]
struct Case {
    what: String,
    engine: String,
    tenant: String,
    source_name: String,
    format: TelemetryFormat,
    compression: CompressionType,
    partition_time: DateTime<Utc>,
    bucket: String,
    prefix: String,
    path_template: String,
    marker: ProgressMarker,
    object_sha256: String,
    batch_id: String,
    keys: Keys,
}

#[test]
fn every_golden_key_is_the_key_this_build_derives() {
    let text = std::fs::read_to_string(fixtures().join("object-keys/keys.json")).unwrap();
    let cases: Vec<Case> = serde_json::from_str(&text).expect("the golden keys parse");
    for source in ["file", "syslog_spool", "kafka"] {
        assert!(
            cases
                .iter()
                .any(|c| c.marker.source_type().as_str() == source),
            "no golden key for a {source} source"
        );
    }
    for case in &cases {
        let what = &case.what;
        let context = PartitionContext::new(
            &case.tenant,
            &case.source_name,
            case.format.clone(),
            case.partition_time,
        );
        let resolved = resolve_template(&case.path_template, &context);
        assert_eq!(resolved, case.keys.resolved_prefix, "{what}: the partition");
        let name = build_object_name(
            &case.engine,
            &case.source_name,
            &case.marker,
            &case.object_sha256,
        );
        assert_eq!(
            object_uri(
                &case.bucket,
                &case.prefix,
                &resolved,
                &name,
                case.format.clone(),
                case.compression
            ),
            case.keys.object,
            "{what}: the object"
        );
        let manifest = manifest_uri(&case.bucket, &case.prefix, &resolved, &case.batch_id);
        assert_eq!(manifest, case.keys.manifest, "{what}: the manifest");
        assert_eq!(
            receipt_uri(&manifest).as_deref(),
            Some(case.keys.receipt.as_str()),
            "{what}: the receipt"
        );
    }
}

fn released(name: &str) -> VtopManifest {
    let bytes = std::fs::read(fixtures().join("manifests").join(name)).unwrap();
    ParsedManifest::from_slice(&bytes)
        .unwrap_or_else(|e| panic!("{name}: {e}"))
        .fields()
        .clone()
}

/// The seal time as the batch id carries it: `vtop-<%Y%m%dT%H%M%SZ>-...`.
fn sealed_at(batch_id: &str) -> DateTime<Utc> {
    let stamp = batch_id.split('-').nth(1).expect("a stamp in the batch id");
    NaiveDateTime::parse_from_str(stamp, "%Y%m%dT%H%M%SZ")
        .unwrap_or_else(|e| panic!("{batch_id}: {e}"))
        .and_utc()
}

/// The partition and the manifest key of a released manifest, rebuilt from
/// what the manifest records about its batch.
fn assert_partition_and_manifest_key(name: &str, m: &VtopManifest, bucket: &str, prefix: &str) {
    let context = PartitionContext::new(
        &m.tenant,
        &m.source_name,
        m.format.clone(),
        sealed_at(&m.batch_id),
    );
    let resolved = resolve_template(&m.partitioning.path_template, &context);
    assert_eq!(resolved, m.partitioning.resolved_prefix, "{name}");
    assert_eq!(
        manifest_uri(bucket, prefix, &resolved, &m.batch_id),
        m.manifest.uri,
        "{name}"
    );
    // The clock and the random suffix aside, this build gives the batch the id
    // the release gave it.
    let now = build_batch_id(&m.source_name, &m.source_progress);
    let fixed = |id: &str| {
        let tail = id
            .split_once('-')
            .and_then(|(_, rest)| rest.split_once('-'));
        let tail = tail.expect("a stamp").1;
        tail.rsplit_once('-').expect("a suffix").0.to_owned()
    };
    assert_eq!(fixed(&now), fixed(&m.batch_id), "{name}: the batch id");
}

/// Every manifest in a `v*` directory was written by a release that names an
/// object by its source, range and bytes (v0.9.0 and later).
#[test]
fn a_released_derived_key_is_the_key_this_build_derives() {
    let mut checked = 0;
    for dir in std::fs::read_dir(fixtures().join("manifests")).unwrap() {
        let dir = dir.unwrap();
        let tag = dir.file_name().into_string().unwrap();
        if !dir.path().is_dir() || !tag.starts_with('v') {
            continue;
        }
        for file in std::fs::read_dir(dir.path()).unwrap() {
            let file = file.unwrap().file_name().into_string().unwrap();
            if !file.ends_with(".manifest.json") {
                continue;
            }
            let name = format!("{tag}/{file}");
            let m = released(&name);
            // scripts/compat/manifest-scenario.sh: the bucket, no prefix, and
            // the engine's name.
            assert_partition_and_manifest_key(&name, &m, "telemetry-data", "");
            let stem = build_object_name(
                "compat-manifest",
                &m.source_name,
                &m.source_progress,
                &m.object.checksum,
            );
            assert_eq!(
                object_uri(
                    "telemetry-data",
                    "",
                    &m.partitioning.resolved_prefix,
                    &stem,
                    m.format.clone(),
                    m.compression
                ),
                m.object.uri,
                "{name}: a replay under this build looks for the object at this key"
            );
            checked += 1;
        }
    }
    assert!(checked >= 4, "the v0.11.2 manifests are here: {checked}");
}

/// Before v0.9.0 an object was named by its batch id. It is the fallback key
/// of this build too, for a batch with no digest to name it by.
#[test]
fn a_key_named_by_the_batch_id_is_as_releases_before_v0_9_0_wrote_it() {
    for name in [
        "v0.7.0-signed.json",
        "v0.7.0-unsigned.json",
        "v0.8.0-signed.json",
        "v0.8.0-unsigned.json",
    ] {
        let m = released(name);
        assert_partition_and_manifest_key(name, &m, "archive", "fixtures");
        assert_eq!(
            object_uri(
                "archive",
                "fixtures",
                &m.partitioning.resolved_prefix,
                &m.batch_id,
                m.format.clone(),
                m.compression
            ),
            m.object.uri,
            "{name}"
        );
    }
}
