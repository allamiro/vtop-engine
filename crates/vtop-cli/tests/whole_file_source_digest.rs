//! A finished file archived with `sources.file.whole_file: true`,
//! `compression.type: none` and `checksum.algorithm: sha256` is stored byte
//! for byte, so the SHA-256 the ledger and the manifest record for its object
//! is the `sha256sum` of the source file. The verified-migration and
//! science-archive guides (docs/operate/verified-migration.md and
//! docs/operate/science-archive.md) tell an operator to compare the two
//! with standard tools; these tests are what makes that true.
//!
//! The unit tests of whole-file reading are in
//! `crates/vtop-adapters/src/file_source.rs` (`whole_file_mode_*`,
//! `a_whole_file_record_*`); they stop at the adapter. This file drives the
//! whole engine: read, seal, write the staged object, checksum, upload,
//! manifest, verify and commit.
//!
//! The expected digest is pinned as a literal produced by `sha256sum` (GNU
//! coreutils) and `shasum -a 256` over the same bytes, so the check does not
//! rest on the engine's own SHA-256 code; where a `sha256sum` binary is on
//! the PATH the test also runs it on the source file.

use std::path::Path;
use std::sync::Arc;

use vtop_cli::testkit::file_config;
use vtop_cli::Engine;
use vtop_core::config::{StreamsConfig, VtopConfig};
use vtop_core::manifest::ParsedManifest;
use vtop_core::state_machine::BatchState;
use vtop_core::types::{ChecksumAlgorithm, CompressionType, ProgressMarker, SourceType};
use vtop_state::{BatchRecord, StateStore, VerificationClass};
use vtop_upload::{MockBackend, UploadBackend};

/// Size of the payload: three 64 KiB parts and a short fourth, so the
/// multipart case below has a final part shorter than the others.
const PAYLOAD_LEN: u64 = 196_613;

/// `sha256sum` of [`payload`]'s bytes, computed outside this repository:
/// `python3 -c 'import sys; sys.stdout.buffer.write(bytes(((i*2654435761)>>13)&0xff
/// for i in range(196613)))' > p.bin; sha256sum p.bin` (the same with
/// `shasum -a 256`).
const PAYLOAD_SHA256SUM: &str = "f9ff16c7720d3dec15bf549853c638048b89fb56f7c5f3a4c5a8d903a21a9a89";

/// Binary content with no line structure: newlines, carriage returns and NUL
/// bytes scattered through it, and not valid UTF-8. A line-framed write, a
/// newline appended at the end or a text conversion would each change it.
fn payload() -> Vec<u8> {
    (0..PAYLOAD_LEN)
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
        .collect()
}

/// The `sha256sum` (or `shasum -a 256`) of `path`, when either tool is on the
/// PATH; `None` when neither is, so the test still runs on a host without
/// them and relies on the pinned literal alone.
fn system_sha256sum(path: &Path) -> Option<String> {
    let attempts: [(&str, &[&str]); 2] = [("sha256sum", &[]), ("shasum", &["-a", "256"])];
    for (tool, args) in attempts {
        let Ok(out) = std::process::Command::new(tool)
            .args(args)
            .arg(path)
            .output()
        else {
            continue;
        };
        assert!(
            out.status.success(),
            "{tool} failed on {}: {}",
            path.display(),
            String::from_utf8_lossy(&out.stderr)
        );
        let text = String::from_utf8(out.stdout).expect("checksum tool output is text");
        let digest = text.split_whitespace().next().expect("a digest").to_owned();
        return Some(digest);
    }
    None
}

/// The migration profile: whole files, stored uncompressed, SHA-256, strong
/// verification required and a versioned bucket.
fn profile(dir: &Path, input: &Path) -> VtopConfig {
    let mut cfg = file_config(
        dir.join("work").to_str().unwrap(),
        &format!("sqlite://{}", dir.join("state.db").display()),
        vec![input.to_string_lossy().into_owned()],
        "mock",
    );
    cfg.sources.file.as_mut().unwrap().whole_file = true;
    cfg.compression.kind = CompressionType::None;
    cfg.checksum.algorithm = ChecksumAlgorithm::Sha256;
    cfg.upload.require_strong_verification = true;
    cfg.upload.require_object_versioning = true;
    cfg
}

/// Archive the one input file in a single engine pass against `backend`,
/// returning the committed row, the stored object's bytes and the bytes of
/// its manifest at the pinned version.
async fn archive(cfg: VtopConfig, backend: Arc<MockBackend>) -> (BatchRecord, Vec<u8>, Vec<u8>) {
    let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
        .await
        .unwrap();
    engine.backend = backend.clone() as Arc<dyn UploadBackend>;
    let outcomes = engine.process_once(SourceType::File).await.unwrap();
    assert_eq!(outcomes.len(), 1, "one file is one batch: {outcomes:?}");
    assert!(outcomes[0].committed, "{outcomes:?}");
    let row = engine
        .store
        .get_batch(&outcomes[0].batch_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.state, BatchState::SourceCommitted, "{row:?}");
    assert_eq!(row.record_count, Some(1), "the whole file is one record");
    let object = backend
        .get_object(row.object_uri.as_deref().unwrap())
        .await
        .unwrap();
    let manifest = backend
        .get_manifest_pinned(
            row.manifest_uri.as_deref().unwrap(),
            row.manifest_version_id.as_deref().unwrap(),
            1 << 20,
        )
        .await
        .unwrap();
    (row, object, manifest)
}

/// Write the payload as the source file and check the pinned digest is the
/// payload's before anything is archived, so a wrong literal fails here and
/// not as an engine bug.
fn write_source(dir: &Path) -> std::path::PathBuf {
    let bytes = payload();
    assert!(bytes.contains(&b'\n') && bytes.contains(&b'\r') && bytes.contains(&0));
    assert!(std::str::from_utf8(&bytes).is_err(), "binary, not text");
    let input = dir.join("instrument-run-0001.bin");
    std::fs::write(&input, &bytes).unwrap();
    if let Some(system) = system_sha256sum(&input) {
        assert_eq!(system, PAYLOAD_SHA256SUM, "the system tool and the literal");
    }
    assert_eq!(
        vtop_core::checksum::sha256_bytes(&bytes),
        PAYLOAD_SHA256SUM,
        "the pinned literal is the payload's sha256sum"
    );
    input
}

/// The digest of the archived object, as the ledger and the manifest record
/// it, and as the stored bytes hash, is the `sha256sum` of the source file.
fn assert_digests_match_the_source(
    row: &BatchRecord,
    object: &[u8],
    manifest: &[u8],
    input: &Path,
) {
    let source = std::fs::read(input).unwrap();
    assert_eq!(object.len() as u64, PAYLOAD_LEN, "stored size");
    assert!(
        object == source.as_slice(),
        "the stored object is the file, byte for byte"
    );
    assert_eq!(
        vtop_core::checksum::sha256_bytes(object),
        PAYLOAD_SHA256SUM,
        "sha256 of the stored object"
    );
    assert_eq!(
        row.object_sha256.as_deref(),
        Some(PAYLOAD_SHA256SUM),
        "the ledger's object digest"
    );
    assert_eq!(row.object_size_bytes, Some(PAYLOAD_LEN as i64));

    let parsed = ParsedManifest::from_slice(manifest).unwrap();
    parsed.verify_authentication(None).unwrap();
    let fields = parsed.fields();
    assert_eq!(fields.compression, CompressionType::None);
    assert_eq!(fields.object.checksum_algorithm, "sha256");
    assert_eq!(
        fields.object.checksum, PAYLOAD_SHA256SUM,
        "the manifest's object.checksum"
    );
    assert_eq!(fields.object.size_bytes, PAYLOAD_LEN);
    let ProgressMarker::File {
        path,
        start_byte,
        end_byte,
        file_size,
        ..
    } = &fields.source_progress
    else {
        panic!("a file marker: {:?}", fields.source_progress);
    };
    assert_eq!(path.as_str(), input.to_str().unwrap());
    assert_eq!(
        (*start_byte, *end_byte, *file_size),
        (0, PAYLOAD_LEN, PAYLOAD_LEN),
        "the manifest covers the whole file"
    );
}

/// A single PUT, verified from the SHA-256 the store computed over what it
/// stored (`store_checksum`).
#[tokio::test]
async fn a_whole_file_stored_uncompressed_has_the_sha256sum_of_its_source() {
    let dir = tempfile::tempdir().unwrap();
    let input = write_source(dir.path());
    let cfg = profile(dir.path(), &input);
    assert!(
        PAYLOAD_LEN < cfg.upload.multipart_threshold_bytes,
        "below the default threshold: one PUT"
    );
    let backend = Arc::new(MockBackend::new().with_s3_checksum_semantics());
    let (row, object, manifest) = archive(cfg, backend).await;
    assert_eq!(row.verification_class, Some(VerificationClass::Strong));
    assert_digests_match_the_source(&row, &object, &manifest, &input);
}

/// Above `multipart_threshold_bytes` the object goes up in parts, the store
/// keeps no whole-object SHA-256 and the engine verifies by reading the
/// object back. The digest it records is still the whole file's, not a
/// checksum of part checksums.
#[tokio::test]
async fn a_multipart_whole_file_still_records_the_sha256sum_of_its_source() {
    let dir = tempfile::tempdir().unwrap();
    let input = write_source(dir.path());
    let mut cfg = profile(dir.path(), &input);
    cfg.upload.multipart_threshold_bytes = 64 * 1024;
    cfg.upload.multipart_part_size_bytes = 64 * 1024;
    let backend = Arc::new(MockBackend::new().with_s3_checksum_semantics());
    let (row, object, manifest) = archive(cfg, backend.clone()).await;
    assert_eq!(row.verification_class, Some(VerificationClass::Strong));
    assert_eq!(
        backend.multipart_parts_uploaded(),
        4,
        "three 64 KiB parts and a short last one"
    );
    assert_digests_match_the_source(&row, &object, &manifest, &input);
}

/// With the default codec the stored object is compressed, so its digest is
/// not the source file's: comparing with `sha256sum` needs the object
/// decompressed first. The guides say so; this keeps them honest.
#[tokio::test]
async fn a_compressed_whole_file_does_not_have_the_sha256sum_of_its_source() {
    let dir = tempfile::tempdir().unwrap();
    let input = write_source(dir.path());
    let mut cfg = profile(dir.path(), &input);
    cfg.compression.kind = CompressionType::Gzip;
    let backend = Arc::new(MockBackend::new().with_s3_checksum_semantics());
    let (row, object, manifest) = archive(cfg, backend).await;
    assert_eq!(&object[..2], &[0x1f, 0x8b], "a gzip stream");
    let parsed = ParsedManifest::from_slice(&manifest).unwrap();
    let fields = parsed.fields();
    assert_eq!(fields.compression, CompressionType::Gzip);
    assert_ne!(fields.object.checksum, PAYLOAD_SHA256SUM);
    assert_ne!(row.object_sha256.as_deref(), Some(PAYLOAD_SHA256SUM));
    assert_eq!(
        fields.object.checksum,
        vtop_core::checksum::sha256_bytes(&object),
        "the recorded digest is the compressed object's"
    );
}
