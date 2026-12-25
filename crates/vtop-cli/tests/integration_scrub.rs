//! `vtopctl scrub` (#628): committed objects are read back and verified again.
//!
//! Once a batch is SOURCE_COMMITTED nothing used to read its object again, so
//! an object replaced with same-size bytes, deleted by a lifecycle rule, or a
//! manifest rewritten in place went unnoticed until someone fetched the data.
//! These tests archive real batches through the pipeline into the in-memory
//! mock store (or onto disk with `localfs`, for the command end to end), damage
//! the store the ways the issue names, and check that a scrub reports exactly
//! the damaged batch, with the right result, and nothing else.

use std::collections::BTreeSet;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use clap::Parser;
use vtop_cli::coverage::{prune_with_digest, read_digests, write_digest};
use vtop_cli::scrub::{
    self, CommittedBatches, RowOrigin, ScrubOptions, ScrubReport, ScrubResult, ScrubRow,
};
use vtop_cli::testkit::file_config;
use vtop_cli::Engine;
use vtop_core::config::{StreamsConfig, VtopConfig};
use vtop_core::errors::VtopError;
use vtop_core::manifest::{ManifestWriteVersion, VtopManifest};
use vtop_core::state_machine::BatchState;
use vtop_core::types::SourceType;
use vtop_state::{
    BatchPatch, BatchRecord, BatchVisitor, CommittedCursor, CommittedKafkaOffset, SqliteStateStore,
    StateStore, VerificationClass,
};
use vtop_upload::{
    MockBackend, ObjectChecksum, ObjectHead, StoredManifest, StoredObject, UploadBackend,
    VerificationResult,
};

/// An archive of `n` committed batches, one per input file, in a mock store
/// the test keeps a concrete handle to so it can damage it.
struct Archive {
    dir: tempfile::TempDir,
    engine: Engine,
    mock: Arc<MockBackend>,
}

fn write_input(dir: &Path, name: &str, lines: usize) -> PathBuf {
    let path = dir.join(name);
    let mut f = std::fs::File::create(&path).unwrap();
    for i in 0..lines {
        writeln!(f, "{name} record {i}").unwrap();
    }
    path
}

fn config(dir: &Path, inputs: &[PathBuf], backend: &str) -> VtopConfig {
    file_config(
        dir.join("work").to_str().unwrap(),
        &format!("sqlite://{}", dir.join("state.db").display()),
        inputs
            .iter()
            .map(|p| p.to_string_lossy().into_owned())
            .collect(),
        backend,
    )
}

async fn archive_with(n: usize, mac_env: Option<&str>) -> Archive {
    archive_at(n, mac_env, ManifestWriteVersion::default()).await
}

/// [`archive_with`] at manifest version 0.3. The tests that forge a manifest
/// edit its decoded fields, recompute the self-hash and re-encode it, which
/// only the 0.1 to 0.3 scheme allows: a 0.4 manifest is hashed over its
/// stored bytes (`VtopManifest::self_hash` refuses it). 0.4 forgeries are in
/// the mixed-archive test below.
async fn legacy_archive_with(n: usize, mac_env: Option<&str>) -> Archive {
    archive_at(n, mac_env, ManifestWriteVersion::V0_3).await
}

async fn archive_at(n: usize, mac_env: Option<&str>, version: ManifestWriteVersion) -> Archive {
    let dir = tempfile::tempdir().unwrap();
    let inputs: Vec<PathBuf> = (0..n)
        .map(|i| write_input(dir.path(), &format!("app-{i}.log"), 3 + i))
        .collect();
    let mut cfg = config(dir.path(), &inputs, "mock");
    cfg.manifest_mac_key_env = mac_env.map(str::to_owned);
    cfg.manifest.write_version = version;
    let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
        .await
        .unwrap();
    let mock = Arc::new(MockBackend::new());
    engine.backend = mock.clone();
    let outcomes = engine.process_once(SourceType::File).await.unwrap();
    assert_eq!(outcomes.len(), n, "one batch per input file");
    assert!(outcomes.iter().all(|o| o.committed), "{outcomes:?}");
    Archive { dir, engine, mock }
}

async fn archive(n: usize) -> Archive {
    archive_with(n, None).await
}

impl Archive {
    async fn ledger(&self) -> Vec<BatchRecord> {
        let mut rows = self.engine.store.list_batches().await.unwrap();
        rows.sort_by(|a, b| a.batch_id.cmp(&b.batch_id));
        rows
    }

    async fn rows(&self) -> Vec<ScrubRow> {
        scrub::committed_rows(self.engine.store.list_batches().await.unwrap(), Vec::new())
    }

    async fn scrub(&self, opts: &ScrubOptions) -> ScrubReport {
        self.scrub_rows(self.rows().await, opts).await
    }

    async fn scrub_rows(&self, rows: Vec<ScrubRow>, opts: &ScrubOptions) -> ScrubReport {
        self.engine.scrub(rows, opts).await.unwrap()
    }

    /// Store `bytes` at `uri` as the CURRENT object, the way an overwrite or a
    /// misbehaving writer would.
    async fn overwrite(&self, uri: &str, bytes: &[u8], manifest: bool) {
        let staged = self.dir.path().join("overwrite.bin");
        std::fs::write(&staged, bytes).unwrap();
        if manifest {
            self.mock.put_manifest(&staged, uri, None).await.unwrap();
        } else {
            self.mock.put_object(&staged, uri, None).await.unwrap();
        }
    }

    async fn stored_manifest(&self, row: &BatchRecord) -> VtopManifest {
        let bytes = self
            .mock
            .get_manifest_pinned(
                row.manifest_uri.as_deref().unwrap(),
                row.manifest_version_id.as_deref().unwrap(),
                1 << 20,
            )
            .await
            .unwrap();
        serde_json::from_slice(&bytes).unwrap()
    }
}

fn opts() -> ScrubOptions {
    ScrubOptions::default()
}

/// The findings as `(batch_id, result)`, for exact comparison.
fn findings(report: &ScrubReport) -> Vec<(String, ScrubResult)> {
    report
        .findings
        .iter()
        .map(|f| (f.batch_id.clone(), f.result))
        .collect()
}

fn count(report: &ScrubReport, result: ScrubResult) -> u64 {
    report.results.get(result.as_str()).copied().unwrap_or(0)
}

#[tokio::test]
async fn an_intact_archive_scrubs_clean() {
    let a = archive(3).await;
    let report = a.scrub(&opts()).await;
    assert!(report.passed, "{report:#?}");
    assert_eq!(report.committed_rows, 3);
    assert_eq!(report.checked, 3);
    assert_eq!(count(&report, ScrubResult::Ok), 3, "{report:#?}");
    assert!(report.findings.is_empty(), "{report:#?}");
    // Every result is reported, at zero when nothing had it, so a consumer
    // of the JSON never confuses an absent key with a clean one.
    for result in ScrubResult::ALL {
        assert!(report.results.contains_key(result.as_str()), "{result:?}");
    }
}

/// The scrub's `limited` is recovery's size-only (#629, #651): the backend
/// passed the object with `backend_limited`. Batches committed that way under
/// the `require_strong_verification: false` opt-out (as the testkit config
/// sets it) are counted as `limited` and are not findings.
#[tokio::test]
async fn a_size_only_pass_is_limited_and_not_a_finding() {
    let dir = tempfile::tempdir().unwrap();
    let inputs = vec![write_input(dir.path(), "a.log", 3)];
    let cfg = config(dir.path(), &inputs, "mock");
    assert!(!cfg.upload.require_strong_verification);
    let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
        .await
        .unwrap();
    engine.backend = Arc::new(MockBackend::limited());
    assert!(engine.process_once(SourceType::File).await.unwrap()[0].committed);

    let rows = scrub::committed_rows(engine.store.list_batches().await.unwrap(), Vec::new());
    let report = engine.scrub(rows, &opts()).await.unwrap();
    assert!(report.passed, "{report:#?}");
    assert_eq!(count(&report, ScrubResult::Limited), 1, "{report:#?}");
    assert_eq!(count(&report, ScrubResult::Ok), 0);
}

/// One flipped byte, size unchanged: the shape a HEAD cannot see.
#[tokio::test]
async fn a_corrupted_object_byte_is_reported_as_mismatched() {
    let a = archive(3).await;
    let ledger = a.ledger().await;
    let victim = &ledger[1];
    a.mock.corrupt(victim.object_uri.as_deref().unwrap());

    let report = a.scrub(&opts()).await;
    assert!(!report.passed);
    assert_eq!(
        findings(&report),
        vec![(victim.batch_id.clone(), ScrubResult::Mismatched)],
        "{report:#?}"
    );
    assert_eq!(count(&report, ScrubResult::Ok), 2);
    assert_eq!(count(&report, ScrubResult::Mismatched), 1);
}

/// What `audit-coverage --check-storage` finds at the object store.
async fn check_storage(engine: &Engine) -> Vec<vtop_cli::coverage::StorageFinding> {
    use vtop_cli::coverage::{audit_ledger, OrphanOptions, STORAGE_PAGE};
    let digests = std::path::Path::new("/nonexistent/no-digests");
    let store = engine.store.as_ref();
    let (_, check) = audit_ledger(store, digests, &OrphanOptions::default())
        .await
        .unwrap();
    let checked = check
        .run(engine.backend.as_ref(), store, digests, STORAGE_PAGE)
        .await;
    assert!(checked.incomplete.is_none(), "{checked:?}");
    checked.findings
}

/// The issue's "done when": an object replaced with same-size bytes. The
/// existing HEAD-only `audit-coverage --check-storage` passes it; the scrub
/// must not.
#[tokio::test]
async fn an_object_replaced_with_same_size_bytes_is_reported_where_a_head_check_is_not() {
    let a = archive(2).await;
    let ledger = a.ledger().await;
    let victim = &ledger[0];
    let uri = victim.object_uri.as_deref().unwrap();
    let size = victim.object_size_bytes.unwrap() as usize;
    a.overwrite(uri, &vec![0x42; size], false).await;

    let head_only = check_storage(&a.engine).await;
    assert!(
        head_only.is_empty(),
        "a HEAD sees the right size and cannot tell: {head_only:?}"
    );

    let report = a.scrub(&opts()).await;
    assert_eq!(
        findings(&report),
        vec![(victim.batch_id.clone(), ScrubResult::Mismatched)],
        "{report:#?}"
    );
}

#[tokio::test]
async fn a_deleted_object_is_reported_as_missing() {
    let a = archive(3).await;
    let ledger = a.ledger().await;
    let victim = &ledger[2];
    a.mock
        .delete_object(victim.object_uri.as_deref().unwrap())
        .await
        .unwrap();

    let report = a.scrub(&opts()).await;
    assert!(!report.passed);
    assert_eq!(
        findings(&report),
        vec![(victim.batch_id.clone(), ScrubResult::Missing)],
        "{report:#?}"
    );
    let detail = &report.findings[0].detail;
    assert!(
        detail.contains("object"),
        "the finding names what is missing: {detail}"
    );
}

/// A deleted pinned manifest version (retention expiry, a privileged
/// versioned delete) fails closed: no falling back to the current key.
#[tokio::test]
async fn a_deleted_pinned_manifest_version_is_reported_as_missing() {
    let a = archive(2).await;
    let ledger = a.ledger().await;
    let victim = &ledger[0];
    a.mock.delete_version(
        victim.manifest_uri.as_deref().unwrap(),
        victim.manifest_version_id.as_deref().unwrap(),
    );

    let report = a.scrub(&opts()).await;
    assert_eq!(
        findings(&report),
        vec![(victim.batch_id.clone(), ScrubResult::Missing)],
        "{report:#?}"
    );
}

/// The manifest's current key rewritten in place while the pinned version
/// survives: anyone reading the archive by key now reads the forgery, so the
/// scrub reports it even though the version the ledger pinned is intact.
#[tokio::test]
async fn a_manifest_overwritten_at_its_current_key_is_reported() {
    let a = legacy_archive_with(2, None).await;
    let ledger = a.ledger().await;
    let victim = &ledger[1];
    let mut forged = a.stored_manifest(victim).await;
    forged.record_count += 1;
    forged.manifest.sha256 = forged.self_hash().unwrap();
    a.overwrite(
        victim.manifest_uri.as_deref().unwrap(),
        &forged.to_json_bytes().unwrap(),
        true,
    )
    .await;

    let report = a.scrub(&opts()).await;
    assert_eq!(
        findings(&report),
        vec![(victim.batch_id.clone(), ScrubResult::Mismatched)],
        "{report:#?}"
    );
    let detail = &report.findings[0].detail;
    assert!(detail.contains("current key"), "{detail}");
}

/// A row with no pinned version (a legacy row, or a store without versions)
/// is read at the current key, so a tampered manifest there is the one the
/// scrub authenticates: an edited body fails its self-hash, and a forgery with
/// a recomputed self-hash still fails the ledger's binding.
#[tokio::test]
async fn a_tampered_manifest_on_an_unpinned_row_is_reported_as_unauthenticated() {
    let a = legacy_archive_with(3, None).await;
    let ledger = a.ledger().await;

    // Edited in place: the embedded self-hash no longer matches.
    let edited = &ledger[0];
    let mut body = a.stored_manifest(edited).await;
    body.record_count += 7;
    a.overwrite(
        edited.manifest_uri.as_deref().unwrap(),
        &body.to_json_bytes().unwrap(),
        true,
    )
    .await;

    // Forged: self-hash recomputed, so only the ledger's manifest digest
    // tells it from the real one.
    let forged_row = &ledger[1];
    let mut forged = a.stored_manifest(forged_row).await;
    forged.record_count += 1;
    forged.manifest.sha256 = forged.self_hash().unwrap();
    a.overwrite(
        forged_row.manifest_uri.as_deref().unwrap(),
        &forged.to_json_bytes().unwrap(),
        true,
    )
    .await;

    let rows: Vec<ScrubRow> = a
        .rows()
        .await
        .into_iter()
        .map(|mut row| {
            row.record.manifest_version_id = None;
            row
        })
        .collect();
    let report = a.scrub_rows(rows, &opts()).await;
    let mut got = findings(&report);
    got.sort();
    let mut want = vec![
        (edited.batch_id.clone(), ScrubResult::Unauthenticated),
        (forged_row.batch_id.clone(), ScrubResult::Unauthenticated),
    ];
    want.sort();
    assert_eq!(got, want, "{report:#?}");
    assert_eq!(count(&report, ScrubResult::Ok), 1);
}

/// With a manifest key configured, a manifest whose MAC does not verify is
/// unauthenticated even when its self-hash and everything else agree.
#[tokio::test]
async fn a_manifest_with_a_bad_mac_is_reported_as_unauthenticated() {
    let env = format!("VTOP_TEST_SCRUB_MAC_{}", std::process::id());
    std::env::set_var(&env, "5a".repeat(32));
    let a = legacy_archive_with(2, Some(&env)).await;
    std::env::remove_var(&env);
    assert!(a.scrub(&opts()).await.passed, "signed archive scrubs clean");

    let ledger = a.ledger().await;
    let victim = &ledger[0];
    // The MAC swapped for a well-formed wrong one: the self-hash and the
    // ledger's manifest digest both exclude the MAC, so only the key tells.
    let mut rebuilt = a.stored_manifest(victim).await;
    assert!(rebuilt.manifest.mac.is_some(), "the archive is signed");
    rebuilt.manifest.mac = Some("00".repeat(32));
    a.overwrite(
        victim.manifest_uri.as_deref().unwrap(),
        &rebuilt.to_json_bytes().unwrap(),
        true,
    )
    .await;
    let rows: Vec<ScrubRow> = a
        .rows()
        .await
        .into_iter()
        .map(|mut row| {
            row.record.manifest_version_id = None;
            row
        })
        .collect();
    let report = a.scrub_rows(rows, &opts()).await;
    assert_eq!(
        findings(&report),
        vec![(victim.batch_id.clone(), ScrubResult::Unauthenticated)],
        "{report:#?}"
    );
    assert!(
        report.findings[0]
            .detail
            .to_ascii_lowercase()
            .contains("mac"),
        "{:?}",
        report.findings[0].detail
    );
}

/// `vtopctl verify-manifest` on one URI: the report of the manifest stored
/// there, checked against `store` as its ledger.
async fn verify_manifest_at(
    a: &Archive,
    store: &dyn vtop_state::StateStore,
    uri: &str,
    keyring: &ManifestKeyring,
) -> vtop_cli::commands::VerifyReport {
    vtop_cli::commands::verify_manifest_deep(store, a.engine.backend.as_ref(), uri, keyring)
        .await
        .unwrap()
}

/// The external tamper evaluation of v0.10.2: another batch's genuine,
/// validly signed manifest copied over this batch's manifest key passed
/// `verify-manifest`, with the MAC on and off and with or without a ledger.
/// Every check it ran was about the manifest's own content, which is intact.
/// The manifest names the key it was written to, and its self-hash and MAC
/// cover that name, so a manifest read from another key is not the one
/// written there: it fails, naming both. The genuine manifest at its own key
/// still passes.
#[tokio::test]
async fn verify_manifest_fails_another_batchs_genuine_manifest_copied_to_this_key() {
    let env = format!("VTOP_TEST_VERIFY_SWAP_MAC_{}", std::process::id());
    for mac in [false, true] {
        if mac {
            std::env::set_var(&env, "5a".repeat(32));
        }
        let a = archive_with(2, mac.then_some(env.as_str())).await;
        let keyring = a.engine.config.resolve_manifest_keyring().unwrap();
        std::env::remove_var(&env);
        let no_ledger = vtop_state::connect_state_store(&format!(
            "sqlite://{}",
            a.dir.path().join("empty.db").display()
        ))
        .await
        .unwrap();
        let ledger = a.ledger().await;
        let (victim, donor) = (&ledger[0], &ledger[1]);
        let victim_uri = victim.manifest_uri.clone().unwrap();
        let donor_uri = donor.manifest_uri.clone().unwrap();

        for store in [a.engine.store.as_ref(), no_ledger.as_ref()] {
            let before = verify_manifest_at(&a, store, &victim_uri, &keyring).await;
            assert!(before.passed, "[mac {mac}] {:#?}", before.lines);
            assert_eq!(before.json["manifest_key_ok"], true, "{:#?}", before.json);
        }

        let donated = a
            .mock
            .get_object_bounded(&donor_uri, 1 << 20)
            .await
            .unwrap();
        a.overwrite(&victim_uri, &donated, true).await;

        for (store, which) in [
            (a.engine.store.as_ref(), "ledger"),
            (no_ledger.as_ref(), "no ledger"),
        ] {
            let swapped = verify_manifest_at(&a, store, &victim_uri, &keyring).await;
            assert!(!swapped.passed, "[mac {mac}, {which}] {:#?}", swapped.lines);
            let line = swapped
                .lines
                .iter()
                .find(|l| l.starts_with("manifest key"))
                .unwrap_or_else(|| panic!("no manifest key line: {:#?}", swapped.lines));
            assert!(
                line.contains("FAILED")
                    && line.contains(&victim_uri)
                    && line.contains(&donor_uri)
                    && line.contains(&donor.batch_id),
                "[mac {mac}, {which}] {line}"
            );
            assert_eq!(
                swapped.json["manifest_key_ok"], false,
                "{:#?}",
                swapped.json
            );
            assert_eq!(swapped.json["manifest_names_uri"], donor_uri.as_str());
            assert_eq!(swapped.json["passed"], false);
            // The other checks are about content, which is intact: only the
            // key binding catches the swap.
            assert_eq!(swapped.json["self_hash_ok"], true);

            let genuine = verify_manifest_at(&a, store, &donor_uri, &keyring).await;
            assert!(genuine.passed, "[mac {mac}, {which}] {:#?}", genuine.lines);
        }
    }
}

/// Rows `prune-ledger` deleted are known only by its digests; the scrub
/// checks them from there, and says where each finding's row came from.
#[tokio::test]
async fn a_pruned_row_is_scrubbed_from_its_digest() {
    let dir = tempfile::tempdir().unwrap();
    let input = write_input(dir.path(), "app.log", 3);
    let cfg = config(dir.path(), std::slice::from_ref(&input), "mock");
    let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
        .await
        .unwrap();
    let mock = Arc::new(MockBackend::new());
    engine.backend = mock.clone();
    assert!(engine.process_once(SourceType::File).await.unwrap()[0].committed);
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(&input)
            .unwrap();
        writeln!(f, "a later record").unwrap();
    }
    assert!(engine.process_once(SourceType::File).await.unwrap()[0].committed);

    let digest_dir = dir.path().join("digests");
    let cutoff = (chrono::Utc::now() + chrono::Duration::days(1)).to_rfc3339();
    let (deleted, _) =
        vtop_cli::coverage::prune_with_digest(engine.store.as_ref(), &cutoff, 100, &digest_dir)
            .await
            .unwrap();
    assert_eq!(
        deleted, 1,
        "the older of the two rows for one path is pruned"
    );
    let (digested, _) = vtop_cli::coverage::read_digests(&digest_dir).unwrap();
    let pruned = digested[0].clone();
    mock.delete_object(pruned.object_uri.as_deref().unwrap())
        .await
        .unwrap();

    let rows = scrub::committed_rows(engine.store.list_batches().await.unwrap(), digested);
    assert_eq!(rows.len(), 2, "the ledger's row and the digest's");
    let report = scrub::scrub(engine.backend.as_ref(), &Default::default(), rows, &opts())
        .await
        .unwrap();
    assert_eq!(
        findings(&report),
        vec![(pruned.batch_id.clone(), ScrubResult::Missing)],
        "{report:#?}"
    );
    assert_eq!(report.findings[0].origin, scrub::RowOrigin::Digest);
}

/// A row both digested and still in the ledger (a prune that crashed between
/// writing its digest and deleting) is checked once, and rows that are not
/// committed are not checked at all.
#[tokio::test]
async fn committed_rows_are_deduplicated_and_uncommitted_rows_skipped() {
    let a = archive(2).await;
    let ledger = a.ledger().await;
    let mut uncommitted = ledger[0].clone();
    uncommitted.batch_id = "vtop-zz-in-flight".into();
    uncommitted.state = BatchState::Verified;
    let mut digested = vec![ledger[1].clone(), uncommitted.clone()];
    digested[0].object_uri = Some("s3://elsewhere/never-read".into());
    let rows = scrub::committed_rows(
        ledger.iter().cloned().chain([uncommitted]).collect(),
        digested,
    );
    let ids: Vec<&str> = rows.iter().map(|r| r.record.batch_id.as_str()).collect();
    assert_eq!(
        ids,
        vec![ledger[0].batch_id.as_str(), ledger[1].batch_id.as_str()]
    );
    assert!(rows.iter().all(|r| r.origin == scrub::RowOrigin::Ledger));
    assert!(a.scrub_rows(rows, &opts()).await.passed);
}

// ---- bounds and resume -----------------------------------------------------

/// `--limit` with a cursor file: each run checks the next slice, the cursor
/// survives between runs, and the run that reaches the end completes the pass
/// and starts the next one from the beginning.
#[tokio::test]
async fn a_cursor_resumes_where_the_last_run_stopped_and_wraps_at_the_end() {
    let a = archive(5).await;
    let ids: Vec<String> = a.ledger().await.into_iter().map(|r| r.batch_id).collect();
    let cursor = a.dir.path().join("scrub.cursor");
    let opts = ScrubOptions {
        limit: Some(2),
        cursor_file: Some(cursor.clone()),
        ..ScrubOptions::default()
    };

    let mut seen = Vec::new();
    for (run, want_complete) in [(0, false), (1, false), (2, true)] {
        let report = a.scrub(&opts).await;
        assert!(report.passed, "run {run}: {report:#?}");
        let progress = report.cursor.as_ref().expect("cursor mode reports it");
        assert_eq!(
            progress.pass_complete, want_complete,
            "run {run}: {progress:?}"
        );
        seen.extend(report.checked_ids.clone());
    }
    assert_eq!(seen, ids, "three runs check every row once, in order");

    let wrapped = a.scrub(&opts).await;
    assert_eq!(
        wrapped.checked_ids,
        ids[..2].to_vec(),
        "the next pass starts at the beginning"
    );
    assert_eq!(wrapped.cursor.as_ref().unwrap().passes_completed, 1);
}

/// A run that dies part-way leaves the cursor at the last object it finished,
/// so the next run neither skips the rest nor re-reads the whole slice.
#[tokio::test]
async fn an_interrupted_run_resumes_after_the_last_object_it_finished() {
    let a = archive(4).await;
    let ids: Vec<String> = a.ledger().await.into_iter().map(|r| r.batch_id).collect();
    let cursor = a.dir.path().join("scrub.cursor");
    let gate = Arc::new(Gate::new(a.mock.clone(), 2));
    let opts = ScrubOptions {
        concurrency: 1,
        cursor_file: Some(cursor.clone()),
        ..ScrubOptions::default()
    };
    let rows = a.rows().await;
    let no_keys = vtop_core::manifest::ManifestKeyring::default();
    let run = scrub::scrub(gate.as_ref(), &no_keys, rows, &opts);
    // The third object's verification never returns: the run is cut off there.
    let cut = tokio::time::timeout(Duration::from_millis(500), run).await;
    assert!(cut.is_err(), "the gated run must still be waiting");

    let report = a
        .scrub(&ScrubOptions {
            cursor_file: Some(cursor),
            ..ScrubOptions::default()
        })
        .await;
    assert_eq!(report.checked_ids, ids[2..].to_vec(), "{report:#?}");
    assert_eq!(
        report.cursor.as_ref().unwrap().resumed_after.as_deref(),
        Some(ids[1].as_str())
    );
}

/// A run killed after it found damage, before its results were published,
/// resumes AT the damage (review of #652). The cursor used to be saved past
/// every finished batch, findings included, so the resumed run started after
/// the damaged batch. The finding reached no report and no metric, and the
/// findings alert stayed silent until the next pass. The cursor now stops
/// advancing at the first finding.
#[tokio::test]
async fn a_run_killed_after_a_finding_resumes_at_the_finding() {
    let a = archive(4).await;
    let ids: Vec<String> = a.ledger().await.into_iter().map(|r| r.batch_id).collect();
    let ledger = a.ledger().await;
    a.mock.corrupt(ledger[1].object_uri.as_deref().unwrap());
    let cursor = a.dir.path().join("scrub.cursor");
    // ids[0] passes, ids[1] is the finding, ids[2] never returns: killed there.
    let gate = Arc::new(Gate::new(a.mock.clone(), 2));
    let opts = ScrubOptions {
        concurrency: 1,
        cursor_file: Some(cursor.clone()),
        ..ScrubOptions::default()
    };
    let no_keys = vtop_core::manifest::ManifestKeyring::default();
    let run = scrub::scrub(gate.as_ref(), &no_keys, a.rows().await, &opts);
    assert!(tokio::time::timeout(Duration::from_millis(500), run)
        .await
        .is_err());

    let resumed = a
        .scrub(&ScrubOptions {
            cursor_file: Some(cursor),
            ..ScrubOptions::default()
        })
        .await;
    assert_eq!(
        resumed.cursor.as_ref().unwrap().resumed_after.as_deref(),
        Some(ids[0].as_str()),
        "the cursor stopped before the finding: {resumed:#?}"
    );
    assert_eq!(
        findings(&resumed),
        vec![(ids[1].clone(), ScrubResult::Mismatched)],
        "the resumed run finds the damage again"
    );
}

/// A run holds its locks from before it reads the previous metrics until it
/// has published (review of #652). Otherwise an overlapping run could publish
/// in between, and the first would overwrite it from its older snapshot,
/// losing counts and the second's finding time. The metrics file is locked
/// too, so overlapping runs without a cursor are covered. A run that finds
/// the lock held is refused and leaves the file alone.
#[tokio::test]
async fn a_run_is_refused_while_another_holds_its_metrics_file() {
    let dir = tempfile::tempdir().unwrap();
    let inputs = vec![write_input(dir.path(), "a.log", 3)];
    let mut cfg = config(dir.path(), &inputs, "localfs");
    cfg.upload.local_path = Some(dir.path().join("store").to_string_lossy().into_owned());
    let config_path = dir.path().join("config.yaml");
    std::fs::write(&config_path, serde_yaml::to_string(&cfg).unwrap()).unwrap();
    {
        let mut engine = Engine::new(cfg.clone(), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        assert!(engine.process_once(SourceType::File).await.unwrap()[0].committed);
    }
    let metrics = dir.path().join("scrub.prom");
    std::fs::write(&metrics, "vtop_scrub_objects_total{result=\"ok\"} 41\n").unwrap();
    // Another run, mid-publication, holds the metrics file's lock.
    let held = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(format!("{}.lock", metrics.display()))
        .unwrap();
    held.try_lock().unwrap();

    let cli = vtop_cli::commands::Cli::try_parse_from([
        "vtopctl",
        "scrub",
        "--config",
        config_path.to_str().unwrap(),
        "--metrics-file",
        metrics.to_str().unwrap(),
    ])
    .unwrap();
    assert_eq!(vtop_cli::commands::dispatch(cli).await, 1, "refused");
    assert_eq!(
        std::fs::read_to_string(&metrics).unwrap(),
        "vtop_scrub_objects_total{result=\"ok\"} 41\n",
        "the other run's file is not overwritten"
    );
    drop(held);
}

#[tokio::test]
async fn a_sample_checks_that_many_rows_and_the_same_seed_picks_the_same_rows() {
    let a = archive(6).await;
    let sample = |seed| ScrubOptions {
        sample: Some(2),
        seed: Some(seed),
        ..ScrubOptions::default()
    };
    let first = a.scrub(&sample(7)).await;
    assert_eq!(first.checked, 2, "{first:#?}");
    assert_eq!(first.sample_seed, Some(7));
    assert_eq!(a.scrub(&sample(7)).await.checked_ids, first.checked_ids);
    // Across seeds the sample moves: over a handful of seeds it reaches more
    // than one pair of rows.
    let mut reached = BTreeSet::new();
    for seed in 0..8 {
        reached.extend(a.scrub(&sample(seed)).await.checked_ids);
    }
    assert!(reached.len() > 2, "{reached:?}");
}

#[tokio::test]
async fn concurrency_never_exceeds_its_bound() {
    let a = archive(8).await;
    let probe = Arc::new(Probe::new(a.mock.clone()));
    let report = scrub::scrub(
        probe.as_ref(),
        &Default::default(),
        a.rows().await,
        &ScrubOptions {
            concurrency: 3,
            ..ScrubOptions::default()
        },
    )
    .await
    .unwrap();
    assert!(report.passed, "{report:#?}");
    let peak = probe.peak.load(Ordering::SeqCst);
    assert!(peak <= 3, "at most 3 objects in flight, saw {peak}");
    assert!(peak >= 2, "and it does run them concurrently, saw {peak}");
}

#[tokio::test]
async fn the_object_rate_limit_spaces_the_reads() {
    let a = archive(5).await;
    let started = std::time::Instant::now();
    let report = a
        .scrub(&ScrubOptions {
            concurrency: 5,
            max_objects_per_sec: Some(20.0),
            ..ScrubOptions::default()
        })
        .await;
    assert!(report.passed);
    // Five objects at 20/s: the first at once, the fifth 200 ms later.
    let took = started.elapsed();
    assert!(
        took >= Duration::from_millis(190),
        "five objects at 20/s took only {took:?}"
    );
}

// ---- a ledger that changes while the scrub runs (#736) -----------------------

/// Later than every row, so that a prune takes all it may.
const FUTURE: &str = "2100-01-01T00:00:00+00:00";

impl Archive {
    /// `files` files archived twice each: `2 * files` batches, of which a
    /// prune may delete the first of each file.
    async fn twice(files: usize) -> Self {
        let mut a = archive(files).await;
        for i in 0..files {
            let path = a.dir.path().join(format!("app-{i}.log"));
            let mut f = std::fs::OpenOptions::new().append(true).open(path).unwrap();
            writeln!(f, "a later record").unwrap();
        }
        let outcomes = a.engine.process_once(SourceType::File).await.unwrap();
        assert_eq!(outcomes.iter().filter(|o| o.committed).count(), files);
        a
    }

    fn digests(&self) -> PathBuf {
        self.dir.path().join("digests")
    }

    async fn ids(&self) -> Vec<String> {
        self.ledger()
            .await
            .into_iter()
            .map(|r| r.batch_id)
            .collect()
    }

    /// The batches a prune deletes.
    async fn prunable(&self) -> Vec<BatchRecord> {
        let rows = self.engine.store.prune_candidates(FUTURE, 100).await;
        let mut rows = rows.unwrap();
        rows.sort_by(|a, b| a.batch_id.cmp(&b.batch_id));
        rows
    }

    async fn delete(&self, uri: &Option<String>) {
        self.mock
            .delete_object(uri.as_deref().unwrap())
            .await
            .unwrap();
    }

    /// The ledger as another process has it open.
    async fn beside(&self) -> Arc<SqliteStateStore> {
        let url = format!("sqlite://{}", self.dir.path().join("state.db").display());
        Arc::new(SqliteStateStore::connect(&url).await.unwrap())
    }

    /// The scrub as the command runs it: the committed ids of the ledger and
    /// of the digests in `digests`, and the rows `page` at a time.
    async fn scrub_ledger(
        &self,
        backend: &dyn UploadBackend,
        digests: &Path,
        page: usize,
        opts: &ScrubOptions,
    ) -> ScrubReport {
        let batches = CommittedBatches::read(self.engine.store.as_ref(), digests)
            .await
            .unwrap()
            .with_page(page);
        scrub::scrub(backend, &Default::default(), batches, opts)
            .await
            .unwrap()
    }
}

/// `execute_raw` takes a literal; a test may leak a few.
async fn sql(store: &SqliteStateStore, sql: String) {
    store
        .execute_raw(Box::leak(sql.into_boxed_str()))
        .await
        .unwrap();
}

/// On a ledger that does not change, the pages report what the whole list
/// does, in every mode and at every page size, with batches in the ledger, in
/// a digest, and in both.
#[tokio::test]
async fn a_scrub_in_pages_reports_what_the_whole_list_does() {
    let a = Archive::twice(4).await;
    let store = a.engine.store.as_ref();
    let (pruned, _) = prune_with_digest(store, FUTURE, 2, &a.digests())
        .await
        .unwrap();
    assert_eq!(pruned, 2);
    // A prune that wrote its digest and did not get to delete.
    write_digest(&a.digests(), FUTURE, &a.ledger().await[1..3]).unwrap();
    let (digested, files) = read_digests(&a.digests()).unwrap();
    let rows = scrub::committed_rows(store.list_batches().await.unwrap(), digested.clone());
    assert_eq!((rows.len(), digested.len(), files), (8, 4, 2));
    a.mock
        .corrupt(rows[1].record.object_uri.as_deref().unwrap());
    a.delete(&rows[3].record.object_uri).await;
    a.delete(&rows[6].record.manifest_uri).await;

    let limit = |limit| ScrubOptions {
        limit: Some(limit),
        ..opts()
    };
    let sample = |n, seed| ScrubOptions {
        sample: Some(n),
        seed: Some(seed),
        ..opts()
    };
    let one = ScrubOptions {
        concurrency: 1,
        ..opts()
    };
    let bounds = [
        opts(),
        one,
        limit(3),
        limit(8),
        sample(3, 7),
        sample(5, 1),
        sample(100, 7),
    ];
    let mut with_findings = 0;
    for page in [1, 2, 3, 7, 8, 9, 500] {
        let same = |mut whole: ScrubReport, paged: ScrubReport, case: &str| {
            assert_eq!(
                (
                    paged.sources.ledger_rows,
                    paged.sources.digest_rows,
                    paged.sources.digest_files
                ),
                (6, 4, 2)
            );
            // The rows in memory name no source, and each has its own cursor.
            whole.sources = paged.sources.clone();
            if let (Some(whole), Some(paged)) = (&mut whole.cursor, &paged.cursor) {
                whole.file = paged.file.clone();
            }
            assert_eq!(paged.checked_ids, whole.checked_ids, "{case}");
            assert_eq!(
                serde_json::to_value(&paged).unwrap(),
                serde_json::to_value(&whole).unwrap(),
                "{case}"
            );
            usize::from(!paged.findings.is_empty())
        };
        for opts in &bounds {
            let whole = a.scrub_rows(rows.clone(), opts).await;
            let paged = a
                .scrub_ledger(a.mock.as_ref(), &a.digests(), page, opts)
                .await;
            with_findings += same(whole, paged, &format!("pages of {page}, {opts:?}"));
        }
        // A pass in slices, and the start of the next one.
        let cursor = |name: &str| ScrubOptions {
            limit: Some(3),
            cursor_file: Some(a.dir.path().join(format!("{name}-{page}.cursor"))),
            ..opts()
        };
        for run in 0..4 {
            let whole = a.scrub_rows(rows.clone(), &cursor("whole")).await;
            let paged = a
                .scrub_ledger(a.mock.as_ref(), &a.digests(), page, &cursor("paged"))
                .await;
            assert_eq!(paged.pass_complete, run == 2);
            with_findings += same(whole, paged, &format!("pages of {page}, run {run}"));
        }
    }
    assert!(with_findings > 20, "{with_findings} reports had a finding");
}

/// A prune in the middle of a run. A batch it deleted before its page is
/// checked from the digest it wrote; one whose row was read already is checked
/// from that row. Each of them has lost its object, so a batch that was passed
/// over would show. And a batch that is in no digest the scrub reads is
/// reported as not checked, never passed over.
#[tokio::test]
async fn a_batch_pruned_while_the_scrub_runs_is_not_passed_over() {
    for (page, digests_elsewhere) in [(1, false), (100, false), (1, true)] {
        let case = format!("pages of {page}, digests elsewhere: {digests_elsewhere}");
        let a = Archive::twice(3).await;
        let ids = a.ids().await;
        let prunable = a.prunable().await;
        assert_eq!((ids.len(), prunable.len()), (6, 3));
        assert_eq!(prunable[0].batch_id, ids[0]);
        for row in &prunable {
            a.delete(&row.object_uri).await;
        }
        let written = if digests_elsewhere {
            a.dir.path().join("elsewhere")
        } else {
            a.digests()
        };
        let beside = a.beside().await;
        let backend = Hook::new(a.mock.clone(), move |request, _| {
            let (beside, written) = (beside.clone(), written.clone());
            Box::pin(async move {
                if request == 0 {
                    let pruned = prune_with_digest(beside.as_ref(), FUTURE, 100, &written).await;
                    assert_eq!(pruned.unwrap().0, 3);
                }
                Ok(())
            })
        });
        let one = ScrubOptions {
            concurrency: 1,
            ..opts()
        };
        let report = a.scrub_ledger(&backend, &a.digests(), page, &one).await;
        assert_eq!(a.ledger().await.len(), 3, "{case}: pruned");
        assert_eq!(report.checked_ids, ids, "{case}");
        assert!(!report.passed, "{case}");

        let found: Vec<(&str, ScrubResult, RowOrigin)> = report
            .findings
            .iter()
            .map(|f| (f.batch_id.as_str(), f.result, f.origin))
            .collect();
        // The first batch's row had been read when the prune ran.
        let expected: Vec<(&str, ScrubResult, RowOrigin)> = prunable
            .iter()
            .enumerate()
            .map(|(i, row)| {
                let (result, origin) = match (i, page, digests_elsewhere) {
                    (0, _, _) | (_, 100, _) => (ScrubResult::Missing, RowOrigin::Ledger),
                    (_, _, false) => (ScrubResult::Missing, RowOrigin::Digest),
                    (_, _, true) => (ScrubResult::Unreadable, RowOrigin::Ledger),
                };
                (row.batch_id.as_str(), result, origin)
            })
            .collect();
        assert_eq!(found, expected, "{case}");
        for finding in &report.findings {
            let not_checked = finding.result == ScrubResult::Unreadable;
            assert_eq!(
                finding.detail.starts_with("not checked"),
                not_checked,
                "{finding:?}"
            );
            if not_checked {
                let read = a.digests().display().to_string();
                assert!(finding.detail.contains(&read), "{finding:?}");
                assert!(finding.detail.contains("--digest-dir"), "{finding:?}");
            }
        }
    }
}

/// A prune between the scrub's read of the ledger and its read of the digests.
/// The digests are read last, and a prune writes its digest first, so the
/// batches it deleted are chosen from as before.
#[tokio::test]
async fn a_prune_between_the_ledger_and_the_digests_hides_no_batch() {
    let a = Archive::twice(3).await;
    let ids = a.ids().await;
    for row in a.prunable().await {
        a.delete(&row.object_uri).await;
    }
    let ledger = PrunedAfterTheScan {
        inner: a.engine.store.clone(),
        digests: a.digests(),
        asked: Mutex::default(),
        refuses: false,
    };
    let digests = a.digests();
    let batches = CommittedBatches::read(&ledger, &digests).await.unwrap();
    assert_eq!(a.ledger().await.len(), 3, "pruned");
    let sources = batches.sources();
    assert_eq!((sources.ledger_rows, sources.digest_rows), (6, 3));
    let report = scrub::scrub(
        a.mock.as_ref(),
        &Default::default(),
        batches.with_page(4),
        &opts(),
    )
    .await
    .unwrap();
    assert_eq!(report.committed_rows, 6, "each batch once");
    assert_eq!(report.checked_ids, ids);
    assert_eq!(count(&report, ScrubResult::Missing), 3);
    assert!(report
        .findings
        .iter()
        .all(|f| f.origin == RowOrigin::Digest));
    assert_eq!(
        *ledger.asked.lock().unwrap(),
        [4, 2],
        "rows asked for at a time"
    );
}

/// A committed batch never goes back to another state. A ledger that says so
/// was changed by hand or restored, and its row no longer says what was
/// archived: not checked, and reported.
#[tokio::test]
async fn a_batch_the_ledger_takes_back_is_not_passed_over() {
    let a = archive(3).await;
    let ids = a.ids().await;
    let (beside, last) = (a.beside().await, ids[2].clone());
    let backend = Hook::new(a.mock.clone(), move |request, _| {
        let (beside, last) = (beside.clone(), last.clone());
        Box::pin(async move {
            if request == 0 {
                sql(
                    &beside,
                    format!("UPDATE batches SET state = 'failed' WHERE batch_id = '{last}'"),
                )
                .await;
            }
            Ok(())
        })
    });
    let report = a.scrub_ledger(&backend, &a.digests(), 1, &opts()).await;
    assert_eq!(
        findings(&report),
        [(ids[2].clone(), ScrubResult::Unreadable)]
    );
    assert!(report.findings[0].detail.starts_with("not checked"));
    assert_eq!(count(&report, ScrubResult::Ok), 2);
}

/// Batches committed while a run goes on are not in it, so it ends however
/// fast the engines beside it commit, and it completes its pass: the pass is
/// over what was committed when it began. The next pass has them. Ids begin
/// with the time of their host, so they can sort before the others too, after
/// its clock was set back.
#[tokio::test]
async fn a_scrub_beside_a_busy_engine_ends_with_the_batches_it_began_with() {
    let a = archive(3).await;
    let ids = a.ids().await;
    let mut row = a.ledger().await.remove(0);
    row.state = BatchState::Batching;
    let beside = a.beside().await;
    let backend = Hook::new(a.mock.clone(), move |request, _| {
        let (beside, mut row) = (beside.clone(), row.clone());
        Box::pin(async move {
            for clock in ["vtop-9", "vtop-0"] {
                row.batch_id = format!("{clock}-committed-at-{request:06}");
                beside.save_batch_state(&row).await.unwrap();
                let commit = "UPDATE batches SET state = 'source_committed' WHERE batch_id";
                sql(&beside, format!("{commit} = '{}'", row.batch_id)).await;
            }
            Ok(())
        })
    });
    let opts = ScrubOptions {
        cursor_file: Some(a.dir.path().join("scrub.cursor")),
        ..opts()
    };
    let digests = a.digests();
    let first = a.scrub_ledger(&backend, &digests, 1, &opts);
    let first = tokio::time::timeout(Duration::from_secs(60), first)
        .await
        .expect("the scrub follows the engine and does not end");
    assert_eq!(first.checked_ids, ids);
    assert!(first.passed && first.pass_complete, "{first:#?}");

    let next = a
        .scrub_ledger(a.mock.as_ref(), &digests, 1, &opts)
        .await
        .checked_ids;
    let new = |clock: &str| next.iter().filter(|id| id.starts_with(clock)).count();
    assert!(new("vtop-9") > 0 && new("vtop-0") > 0, "{next:?}");
    assert!(ids.iter().all(|id| next.contains(id)));
    assert_eq!(next.len(), ids.len() + new("vtop-9") + new("vtop-0"));
}

/// The ledger cannot be read any more when the second page is due. The run
/// ends with a report of the batches it did check, which is no pass and no
/// success; what it found until then is in it; and the run after that goes on
/// at the first batch that was not checked, a prune in between included.
#[tokio::test]
async fn a_run_whose_ledger_fails_reports_what_it_checked_and_resumes_there() {
    for damaged in [false, true] {
        let a = Archive::twice(3).await;
        let ids = a.ids().await;
        if damaged {
            a.mock
                .corrupt(a.ledger().await[1].object_uri.as_deref().unwrap());
        }
        let beside = a.beside().await;
        let state = |state: &str| {
            format!(
                "UPDATE batches SET state = '{state}' WHERE batch_id = '{}'",
                ids[3]
            )
        };
        let (store, unknown) = (beside.clone(), state("archived_twice"));
        let backend = Hook::new(a.mock.clone(), move |request, _| {
            let (store, unknown) = (store.clone(), unknown.clone());
            Box::pin(async move {
                if request == 1 {
                    sql(&store, unknown).await;
                }
                Ok(())
            })
        });
        let cursor = a.dir.path().join("scrub.cursor");
        let opts = ScrubOptions {
            cursor_file: Some(cursor.clone()),
            ..opts()
        };
        let lock = scrub::lock_run(Some(&cursor), None).unwrap();
        let digests = a.digests();
        let batches = CommittedBatches::read(a.engine.store.as_ref(), &digests)
            .await
            .unwrap()
            .with_page(2)
            .with_patience(Duration::from_millis(300));
        let keys = Default::default();
        let run = scrub::scrub_held(&backend, &keys, batches, &opts, &lock);
        let mut report = tokio::time::timeout(Duration::from_secs(60), run)
            .await
            .expect("the scrub waits for a ledger that stays away and does not end")
            .unwrap();
        assert_eq!(report.checked_ids, ids[..2], "{report:#?}");
        assert_eq!(
            (report.checked, report.selected, report.committed_rows),
            (2, 6, 6)
        );
        assert!(!report.passed && !report.pass_complete, "{report:#?}");
        assert_eq!(report.results.values().sum::<u64>(), 2);
        assert_eq!(report.findings.len(), usize::from(damaged));
        let progress = report.cursor.clone().unwrap();
        assert_eq!(progress.next_after.as_ref(), Some(&ids[1]));
        assert!(!progress.pass_complete);

        let verdict = ["scrub INCOMPLETE", "scrub FAILED"][usize::from(damaged)];
        let error = report.outcome().unwrap_err().to_string();
        assert!(
            error.starts_with(verdict) && error.contains("only 2 of 6 batch(es) checked"),
            "{error}"
        );
        let text = report.lines().join("\n");
        let stop = "scrub: INCOMPLETE: 2 of 6 batch(es) checked, then the scrub stopped: ";
        let line = text.lines().find(|line| line.starts_with(stop));
        assert!(line.is_some_and(|l| l.contains("archived_twice")), "{text}");
        assert!(text.ends_with(verdict), "{text}");
        let json = serde_json::to_value(&report).unwrap();
        assert_eq!(json["incomplete"]["checked"], 2);
        assert_eq!(json["incomplete"]["of"], 6);
        assert_eq!(json["passed"], false);

        // The saved cursor waits before a finding until it is published.
        let saved = scrub::parse_cursor(&std::fs::read_to_string(&cursor).unwrap(), "c").unwrap();
        assert_eq!(saved.as_ref(), Some(&ids[usize::from(!damaged)]));
        assert_eq!(report.pending_cursor.is_some(), damaged);
        if let Some(pending) = report.pending_cursor.take() {
            pending.commit(&lock).unwrap();
        }
        drop(lock);

        sql(&beside, state("source_committed")).await;
        let pruned = prune_with_digest(beside.as_ref(), FUTURE, 100, &a.digests()).await;
        assert_eq!(pruned.unwrap().0, 3);
        let resumed = a
            .scrub_ledger(a.mock.as_ref(), &a.digests(), 2, &opts)
            .await;
        assert_eq!(resumed.checked_ids, ids[2..], "each batch once");
        assert!(resumed.passed && resumed.pass_complete, "{resumed:#?}");
        let json = serde_json::to_value(&resumed).unwrap();
        assert!(json.get("incomplete").is_none(), "{json:#}");
        assert_eq!(resumed.cursor.unwrap().passes_completed, 1);
    }
}

/// The ledger, or the digest of a prune that ran meanwhile, cannot be read when
/// the second page is due, and is back a little later. The run waits for it and
/// goes on: each batch is checked once, each finding reported once, and nothing
/// says that the run stopped.
#[tokio::test]
async fn a_scrub_waits_for_a_ledger_that_comes_back() {
    for digest_away in [false, true] {
        let a = Archive::twice(3).await;
        let ids = a.ids().await;
        let prunable = a.prunable().await;
        for row in &prunable {
            a.delete(&row.object_uri).await;
        }
        let (beside, digests) = (a.beside().await, a.digests());
        let back = Arc::new(AtomicUsize::new(0));
        let is_back = back.clone();
        let backend = Hook::new(a.mock.clone(), move |request, _| {
            let (beside, digests, back) = (beside.clone(), digests.clone(), is_back.clone());
            Box::pin(async move {
                // The last request of the first page.
                if request != 1 {
                    return Ok(());
                }
                let pruned = prune_with_digest(beside.as_ref(), FUTURE, 100, &digests).await;
                assert_eq!(pruned.unwrap().0, 3);
                let file = std::fs::read_dir(&digests).unwrap().next().unwrap();
                let file = file.unwrap().path();
                let whole = std::fs::read(&file).unwrap();
                if digest_away {
                    std::fs::write(&file, &whole[..whole.len() / 2]).unwrap();
                } else {
                    sql(&beside, "ALTER TABLE batches RENAME TO away".into()).await;
                }
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(400)).await;
                    back.fetch_add(1, Ordering::SeqCst);
                    if digest_away {
                        std::fs::write(&file, &whole).unwrap();
                    } else {
                        sql(&beside, "ALTER TABLE away RENAME TO batches".into()).await;
                    }
                });
                Ok(())
            })
        });
        let one = ScrubOptions {
            concurrency: 1,
            cursor_file: Some(a.dir.path().join("scrub.cursor")),
            ..opts()
        };
        let report = a.scrub_ledger(&backend, &a.digests(), 2, &one).await;
        let case = format!("digest away: {digest_away}: {report:#?}");
        assert_eq!(back.load(Ordering::SeqCst), 1, "{case}");
        assert!(report.incomplete.is_none(), "{case}");
        assert!(report.pass_complete && !report.passed, "{case}");
        assert_eq!(report.checked_ids, ids, "{case}");
        assert_eq!(backend.requests.load(Ordering::SeqCst), ids.len(), "{case}");
        let missing = |row: &BatchRecord| (row.batch_id.clone(), ScrubResult::Missing);
        let expected: Vec<_> = prunable.iter().map(missing).collect();
        assert_eq!(findings(&report), expected, "{case}");
        assert_eq!(count(&report, ScrubResult::Ok), 3, "{case}");
    }
}

/// A database that refuses the login is not one that is away: asked again and
/// again it can lock the account. The run ends at the first refusal, and does
/// not wait the two minutes it has.
#[tokio::test]
async fn a_scrub_does_not_repeat_a_login_that_is_refused() {
    let a = Archive::twice(3).await;
    let ledger = PrunedAfterTheScan {
        inner: a.engine.store.clone(),
        digests: a.digests(),
        asked: Mutex::default(),
        refuses: true,
    };
    let digests = a.digests();
    let batches = CommittedBatches::read(&ledger, &digests).await.unwrap();
    let (none, opts) = (Default::default(), opts());
    let run = scrub::scrub(a.mock.as_ref(), &none, batches, &opts);
    let report = tokio::time::timeout(Duration::from_secs(60), run)
        .await
        .expect("the scrub waits for a login that is refused")
        .unwrap();
    let stop = report.incomplete.as_ref().expect("the run stopped");
    assert_eq!((stop.checked, stop.of), (0, 6));
    assert!(stop.error.contains("password authentication failed"));
    assert_eq!(
        report.tally(),
        "the run stopped early: 0 of 6 batch(es) checked, 0 finding(s)"
    );
    assert!(!report.passed && !report.pass_complete, "{report:#?}");
    assert_eq!(ledger.asked.lock().unwrap().len(), 1, "logins");
}

/// An object that cannot be read is not one that is wrong, and neither is one
/// that is gone: three results, whatever page each is in. All three fail.
#[tokio::test]
async fn an_unreadable_object_is_told_from_a_wrong_and_a_missing_one() {
    let a = archive(5).await;
    let rows = a.ledger().await;
    let unreadable = rows[1].object_uri.clone().unwrap();
    a.mock.corrupt(rows[2].object_uri.as_deref().unwrap());
    a.delete(&rows[3].object_uri).await;
    for page in [1, 2, 500] {
        let unreadable = unreadable.clone();
        let backend = Hook::new(a.mock.clone(), move |_, uri| {
            let refused = uri == unreadable;
            Box::pin(async move {
                if refused {
                    return Err(VtopError::Upload("http 503 SlowDown".into()));
                }
                Ok(())
            })
        });
        let report = a.scrub_ledger(&backend, &a.digests(), page, &opts()).await;
        assert_eq!(
            findings(&report),
            [
                (rows[1].batch_id.clone(), ScrubResult::Unreadable),
                (rows[2].batch_id.clone(), ScrubResult::Mismatched),
                (rows[3].batch_id.clone(), ScrubResult::Missing),
            ],
            "pages of {page}"
        );
        let detail = &report.findings[0].detail;
        assert!(
            detail.contains("could not be read") && detail.contains("503"),
            "{detail}"
        );
        assert_eq!(count(&report, ScrubResult::Ok), 2);
    }
}

/// No read of the ledger is open while the object store is asked: at each
/// request SQLite can write back its whole WAL and empty it, which it cannot
/// while anybody reads from it.
#[tokio::test]
async fn no_read_of_the_ledger_is_open_during_a_request_to_the_store() {
    use sqlx::Connection;
    let a = archive(5).await;
    let url = format!("sqlite://{}", a.dir.path().join("state.db").display());
    // Whether a checkpoint was held up by a reader. The write puts something
    // into the WAL for it to write back.
    async fn held_up(url: &str) -> bool {
        let mut conn = sqlx::SqliteConnection::connect(url).await.unwrap();
        sqlx::raw_sql("PRAGMA busy_timeout = 200; UPDATE batches SET error_message = 'x'")
            .execute(&mut conn)
            .await
            .unwrap();
        let (busy, _, _): (i64, i64, i64) = sqlx::query_as("PRAGMA wal_checkpoint(TRUNCATE)")
            .fetch_one(&mut conn)
            .await
            .unwrap();
        busy != 0
    }
    // What the check shows of a read that is open.
    let mut reader = sqlx::SqliteConnection::connect(&url).await.unwrap();
    sqlx::raw_sql("BEGIN; SELECT * FROM batches")
        .execute(&mut reader)
        .await
        .unwrap();
    assert!(held_up(&url).await, "the check does not see an open read");
    reader.close().await.unwrap();
    assert!(!held_up(&url).await);

    let requests = Arc::new(AtomicUsize::new(0));
    let asked = requests.clone();
    let backend = Hook::new(a.mock.clone(), move |_, _| {
        let (url, asked) = (url.clone(), asked.clone());
        Box::pin(async move {
            assert!(!held_up(&url).await, "a read of the ledger is open");
            asked.fetch_add(1, Ordering::SeqCst);
            Ok(())
        })
    });
    let one = ScrubOptions {
        concurrency: 1,
        ..opts()
    };
    let report = a.scrub_ledger(&backend, &a.digests(), 2, &one).await;
    assert!(report.passed, "{report:#?}");
    assert_eq!(requests.load(Ordering::SeqCst), 5);
}

// ---- the command, end to end ------------------------------------------------

/// `vtopctl scrub` against an on-disk (`localfs`) archive: exit 0 on a clean
/// archive, non-zero once an object is damaged, and the metrics file counts
/// both runs and keeps the last success.
#[tokio::test]
async fn the_command_exits_non_zero_on_findings_and_writes_metrics() {
    let dir = tempfile::tempdir().unwrap();
    let inputs = vec![
        write_input(dir.path(), "a.log", 3),
        write_input(dir.path(), "b.log", 4),
    ];
    let mut cfg = config(dir.path(), &inputs, "localfs");
    cfg.upload.local_path = Some(dir.path().join("store").to_string_lossy().into_owned());
    let config_path = dir.path().join("config.yaml");
    std::fs::write(&config_path, serde_yaml::to_string(&cfg).unwrap()).unwrap();
    {
        let mut engine = Engine::new(cfg.clone(), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let done = engine.process_once(SourceType::File).await.unwrap();
        assert!(done.iter().all(|o| o.committed) && done.len() == 2);
    }
    let metrics = dir.path().join("scrub.prom");
    let run = || {
        let cli = vtop_cli::commands::Cli::try_parse_from([
            "vtopctl",
            "scrub",
            "--config",
            config_path.to_str().unwrap(),
            "--metrics-file",
            metrics.to_str().unwrap(),
            "--json",
        ])
        .unwrap();
        // On the heap, as `run` below does: the debug build's command future
        // sits close to a test thread's 2 MiB stack, and the ctime #619 adds
        // to a file marker pushed it over on aarch64 Linux.
        Box::pin(vtop_cli::commands::dispatch(cli))
    };

    assert_eq!(run().await, 0, "a clean archive exits 0");
    let text = std::fs::read_to_string(&metrics).unwrap();
    assert!(
        text.contains("vtop_scrub_objects_total{result=\"ok\"} 2"),
        "{text}"
    );
    let success = metric_value(&text, "vtop_scrub_last_success_timestamp_seconds");
    assert!(success > 0.0, "{text}");
    assert_eq!(
        metric_value(&text, "vtop_scrub_last_finding_timestamp_seconds"),
        0.0,
        "no run has found anything yet"
    );

    // Damage one object on disk: same size, different bytes.
    let store = dir.path().join("store");
    let object = find_object(&store);
    let len = std::fs::metadata(&object).unwrap().len() as usize;
    std::fs::write(&object, vec![0u8; len]).unwrap();

    assert_eq!(run().await, 1, "a damaged archive exits non-zero");
    let text = std::fs::read_to_string(&metrics).unwrap();
    assert!(
        text.contains("vtop_scrub_objects_total{result=\"ok\"} 3"),
        "the counter carries across runs: {text}"
    );
    assert!(
        text.contains("vtop_scrub_objects_total{result=\"mismatched\"} 1"),
        "{text}"
    );
    assert_eq!(metric_value(&text, "vtop_scrub_last_run_findings"), 1.0);
    assert_eq!(
        metric_value(&text, "vtop_scrub_last_finding_timestamp_seconds"),
        metric_value(&text, "vtop_scrub_last_run_timestamp_seconds"),
        "the run that found damage stamps it: {text}"
    );
    assert_eq!(
        metric_value(&text, "vtop_scrub_last_success_timestamp_seconds"),
        success,
        "a failed run keeps the last success where it was: {text}"
    );
}

/// A metrics file that exists and cannot be read is an error, not a first
/// run (review of #652): read as absent, it was overwritten with the totals
/// reset and the last success set to "never". Invalid UTF-8 cannot be read as
/// text even by root, where a permission bit would not stop the test.
#[tokio::test]
async fn an_unreadable_metrics_file_fails_the_run_and_is_left_alone() {
    let dir = tempfile::tempdir().unwrap();
    let inputs = vec![write_input(dir.path(), "a.log", 3)];
    let mut cfg = config(dir.path(), &inputs, "localfs");
    cfg.upload.local_path = Some(dir.path().join("store").to_string_lossy().into_owned());
    let config_path = dir.path().join("config.yaml");
    std::fs::write(&config_path, serde_yaml::to_string(&cfg).unwrap()).unwrap();
    {
        let mut engine = Engine::new(cfg.clone(), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        assert!(engine.process_once(SourceType::File).await.unwrap()[0].committed);
    }
    let metrics = dir.path().join("scrub.prom");
    let garbage = vec![0xff, 0xfe, 0x00, 0x80];
    std::fs::write(&metrics, &garbage).unwrap();
    let cli = vtop_cli::commands::Cli::try_parse_from([
        "vtopctl",
        "scrub",
        "--config",
        config_path.to_str().unwrap(),
        "--metrics-file",
        metrics.to_str().unwrap(),
    ])
    .unwrap();
    assert_eq!(
        vtop_cli::commands::dispatch(cli).await,
        1,
        "an intact archive, but the metrics file cannot be carried forward"
    );
    assert_eq!(
        std::fs::read(&metrics).unwrap(),
        garbage,
        "the file the totals live in is not replaced"
    );
}

/// A run whose metrics cannot be published does not count (review of #652).
/// The cursor is saved batch by batch as the run goes. If the metrics file
/// then fails to write, a finding from that slice used to be in neither
/// place: not in the metrics, and the cursor had already moved past it, so
/// the next runs checked later slices and the findings alert stayed silent
/// until the next pass. The cursor is now put back where the run started, so
/// the next run checks the same slice again and publishes what it finds.
#[tokio::test]
async fn a_finding_whose_metrics_could_not_be_published_is_found_again() {
    let dir = tempfile::tempdir().unwrap();
    let inputs = vec![
        write_input(dir.path(), "a.log", 3),
        write_input(dir.path(), "b.log", 4),
        write_input(dir.path(), "c.log", 5),
    ];
    let store = dir.path().join("store");
    let mut cfg = config(dir.path(), &inputs, "localfs");
    cfg.upload.local_path = Some(store.to_string_lossy().into_owned());
    let config_path = dir.path().join("config.yaml");
    std::fs::write(&config_path, serde_yaml::to_string(&cfg).unwrap()).unwrap();
    let first = {
        let mut engine = Engine::new(cfg.clone(), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let done = engine.process_once(SourceType::File).await.unwrap();
        assert!(done.iter().all(|o| o.committed) && done.len() == 3);
        let mut rows = engine.store.list_batches().await.unwrap();
        rows.sort_by(|a, b| a.batch_id.cmp(&b.batch_id));
        rows.remove(0)
    };
    // Damage the batch the first slice checks: same size, different bytes.
    let (bucket, key) = first
        .object_uri
        .as_deref()
        .unwrap()
        .strip_prefix("s3://")
        .unwrap()
        .split_once('/')
        .unwrap();
    let object = store.join(bucket).join(key);
    let len = std::fs::metadata(&object).unwrap().len() as usize;
    std::fs::write(&object, vec![0u8; len]).unwrap();

    let cursor = dir.path().join("scrub.cursor");
    let metrics_dir = dir.path().join("textfile");
    let metrics = metrics_dir.join("scrub.prom");
    let run = || {
        let cli = vtop_cli::commands::Cli::try_parse_from([
            "vtopctl",
            "scrub",
            "--config",
            config_path.to_str().unwrap(),
            "--cursor-file",
            cursor.to_str().unwrap(),
            "--limit",
            "1",
            "--metrics-file",
            metrics.to_str().unwrap(),
        ])
        .unwrap();
        // On the heap, as `run` below does: the debug build's command future
        // sits close to a test thread's 2 MiB stack, and the ctime #619 adds
        // to a file marker pushed it over on aarch64 Linux.
        Box::pin(vtop_cli::commands::dispatch(cli))
    };

    // The write fails AFTER the scrub: a directory where the metrics file's
    // temporary file goes. (A missing metrics directory is refused before
    // any reads, at the lock.) The run finds the damage and cannot publish
    // it.
    std::fs::create_dir_all(&metrics_dir).unwrap();
    let blocker = metrics_dir.join(".scrub.prom.tmp");
    std::fs::create_dir(&blocker).unwrap();
    assert_eq!(run().await, 1);
    assert!(!metrics.exists());
    assert!(
        !cursor.exists(),
        "the cursor is put back where the run started (no cursor yet)"
    );

    // Publication repaired: the next slice is the same one, so the finding
    // is published.
    std::fs::remove_dir(&blocker).unwrap();
    assert_eq!(run().await, 1, "the damaged batch is checked again");
    let text = std::fs::read_to_string(&metrics).unwrap();
    assert!(
        text.contains("vtop_scrub_objects_total{result=\"mismatched\"} 1\n"),
        "{text}"
    );
    assert!(
        metric_value(&text, "vtop_scrub_last_finding_timestamp_seconds") > 0.0,
        "the findings alert can see it: {text}"
    );
}

/// The scrub reads the archive, never the sources, and arms no
/// `delete_after_commit` (#631). A source file is deleted only from the file
/// source's read and commit paths, and a deferred delete is re-armed only by
/// recovery's seeding. The scrub's read-only engine runs none of them, even
/// under a config that deletes committed files at once.
#[tokio::test]
async fn a_scrub_never_deletes_or_rearms_a_committed_source_file() {
    let dir = tempfile::tempdir().unwrap();
    let input = write_input(dir.path(), "a.log", 3);
    let original = std::fs::read(&input).unwrap();
    let mut cfg = config(dir.path(), std::slice::from_ref(&input), "localfs");
    cfg.upload.local_path = Some(dir.path().join("store").to_string_lossy().into_owned());
    {
        let mut engine = Engine::new(cfg.clone(), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        assert!(engine.process_once(SourceType::File).await.unwrap()[0].committed);
    }
    // Now a config under which the engine WOULD delete it, at once.
    let file = cfg.sources.file.as_mut().unwrap();
    file.delete_after_commit = true;
    file.delete_quiet_seconds = 0;
    let config_path = dir.path().join("config.yaml");
    std::fs::write(&config_path, serde_yaml::to_string(&cfg).unwrap()).unwrap();

    let cli = vtop_cli::commands::Cli::try_parse_from([
        "vtopctl",
        "scrub",
        "--config",
        config_path.to_str().unwrap(),
    ])
    .unwrap();
    assert_eq!(vtop_cli::commands::dispatch(cli).await, 0);
    assert_eq!(
        std::fs::read(&input).unwrap(),
        original,
        "the committed source is where it was, unchanged"
    );
}

fn metric_value(text: &str, name: &str) -> f64 {
    text.lines()
        .find_map(|line| line.strip_prefix(&format!("{name} ")))
        .unwrap_or_else(|| panic!("{name} not in {text}"))
        .trim()
        .parse()
        .unwrap()
}

/// The first telemetry object (not a manifest, not a sidecar) under `root`.
fn find_object(root: &Path) -> PathBuf {
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|e| e == "gz") {
                return path;
            }
        }
    }
    panic!("no object under {}", root.display());
}

// ---- test backends -----------------------------------------------------------

/// Delegates to the mock; implements every method the scrub can call.
macro_rules! delegate_backend {
    ($ty:ty, $inner:ident, $verify:item) => {
        #[async_trait]
        impl UploadBackend for $ty {
            async fn put_object(
                &self,
                local_path: &Path,
                object_uri: &str,
                checksum: Option<ObjectChecksum<'_>>,
            ) -> Result<StoredObject, VtopError> {
                self.$inner.put_object(local_path, object_uri, checksum).await
            }
            async fn put_manifest(
                &self,
                local_path: &Path,
                manifest_uri: &str,
                checksum: Option<ObjectChecksum<'_>>,
            ) -> Result<StoredManifest, VtopError> {
                self.$inner
                    .put_manifest(local_path, manifest_uri, checksum)
                    .await
            }
            async fn get_manifest_pinned(
                &self,
                manifest_uri: &str,
                version_id: &str,
                max_bytes: usize,
            ) -> Result<Vec<u8>, VtopError> {
                self.$inner
                    .get_manifest_pinned(manifest_uri, version_id, max_bytes)
                    .await
            }
            fn supports_object_versions(&self) -> bool {
                true
            }
            async fn head_object(&self, object_uri: &str) -> Result<ObjectHead, VtopError> {
                self.$inner.head_object(object_uri).await
            }
            async fn get_object(&self, object_uri: &str) -> Result<Vec<u8>, VtopError> {
                self.$inner.get_object(object_uri).await
            }
            async fn get_object_bounded(
                &self,
                object_uri: &str,
                max_bytes: usize,
            ) -> Result<Vec<u8>, VtopError> {
                self.$inner.get_object_bounded(object_uri, max_bytes).await
            }
            $verify
            async fn delete_object(&self, object_uri: &str) -> Result<(), VtopError> {
                self.$inner.delete_object(object_uri).await
            }
            fn backend_name(&self) -> &'static str {
                "probe"
            }
            fn supports_checksum_verification(&self) -> bool {
                true
            }
            fn supports_multipart(&self) -> bool {
                false
            }
        }
    };
}

/// Counts object verifications in flight, holding each briefly so overlap
/// is observable.
struct Probe {
    inner: Arc<MockBackend>,
    in_flight: AtomicUsize,
    peak: AtomicUsize,
}

impl Probe {
    fn new(inner: Arc<MockBackend>) -> Self {
        Self {
            inner,
            in_flight: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
        }
    }
}

delegate_backend!(
    Probe,
    inner,
    async fn verify_object(
        &self,
        object_uri: &str,
        expected_size: u64,
        expected: Option<ObjectChecksum<'_>>,
    ) -> Result<VerificationResult, VtopError> {
        let now = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(30)).await;
        let result = self
            .inner
            .verify_object(object_uri, expected_size, expected)
            .await;
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        result
    }
);

/// Lets `open` object verifications through, then hangs every later one: a
/// process killed in the middle of its run.
struct Gate {
    inner: Arc<MockBackend>,
    open: AtomicUsize,
}

impl Gate {
    fn new(inner: Arc<MockBackend>, open: usize) -> Self {
        Self {
            inner,
            open: AtomicUsize::new(open),
        }
    }
}

delegate_backend!(
    Gate,
    inner,
    async fn verify_object(
        &self,
        object_uri: &str,
        expected_size: u64,
        expected: Option<ObjectChecksum<'_>>,
    ) -> Result<VerificationResult, VtopError> {
        let left = self.open.load(Ordering::SeqCst);
        if left == 0 {
            std::future::pending::<()>().await;
        }
        self.open.store(left - 1, Ordering::SeqCst);
        self.inner
            .verify_object(object_uri, expected_size, expected)
            .await
    }
);

/// A ledger that is pruned as soon as it has been read once. The scrub reads
/// it in two ways, and any other call is a fault of the scrub.
struct PrunedAfterTheScan {
    inner: Arc<dyn StateStore>,
    digests: PathBuf,
    /// How many rows each read by id asked for.
    asked: Mutex<Vec<usize>>,
    /// Every read by id is a login that the database refuses.
    refuses: bool,
}

#[async_trait]
impl StateStore for PrunedAfterTheScan {
    async fn for_each_batch(&self, visit: &mut BatchVisitor<'_>) -> Result<(), VtopError> {
        self.inner.for_each_batch(visit).await?;
        let pruned = prune_with_digest(self.inner.as_ref(), FUTURE, 100, &self.digests).await?;
        assert_eq!(pruned.0, 3);
        Ok(())
    }
    async fn batches_by_ids(&self, ids: &[String]) -> Result<Vec<BatchRecord>, VtopError> {
        self.asked.lock().unwrap().push(ids.len());
        if self.refuses {
            return Err(VtopError::StateRefused(
                "password authentication failed".into(),
            ));
        }
        self.inner.batches_by_ids(ids).await
    }

    async fn save_batch_state(&self, _: &BatchRecord) -> Result<(), VtopError> {
        unreachable!("a scrub does not write")
    }
    async fn update_batch_state(
        &self,
        _: &str,
        _: BatchState,
        _: &BatchPatch,
    ) -> Result<(), VtopError> {
        unreachable!("a scrub does not write")
    }
    async fn get_batch(&self, _: &str) -> Result<Option<BatchRecord>, VtopError> {
        unreachable!("rows are read a page at a time")
    }
    async fn claim_incomplete_batches(
        &self,
        _: &str,
        _: &str,
        _: &str,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        unreachable!("a scrub does not write")
    }
    async fn renew_claim(&self, _: &str, _: &str) -> Result<bool, VtopError> {
        unreachable!("a scrub does not write")
    }
    async fn max_committed_end_bytes(
        &self,
        _: SourceType,
    ) -> Result<Vec<(String, u64)>, VtopError> {
        unreachable!("not a question of the scrub's")
    }
    async fn committed_cursors(&self, _: SourceType) -> Result<Vec<CommittedCursor>, VtopError> {
        unreachable!("not a question of the scrub's")
    }
    async fn committed_cursors_by_file(
        &self,
        _: SourceType,
    ) -> Result<Vec<CommittedCursor>, VtopError> {
        unreachable!("not a question of the scrub's")
    }
    async fn committed_kafka_offsets(&self) -> Result<Vec<CommittedKafkaOffset>, VtopError> {
        unreachable!("not a question of the scrub's")
    }
    async fn newest_created_at(&self) -> Result<Option<chrono::DateTime<chrono::Utc>>, VtopError> {
        unreachable!("not a question of the scrub's")
    }
    async fn list_batches(&self) -> Result<Vec<BatchRecord>, VtopError> {
        unreachable!("the scrub does not hold the ledger")
    }
    async fn list_incomplete_batches(&self) -> Result<Vec<BatchRecord>, VtopError> {
        unreachable!("not a question of the scrub's")
    }
    async fn list_incomplete_batches_of(
        &self,
        _: SourceType,
    ) -> Result<Vec<BatchRecord>, VtopError> {
        unreachable!("not a question of the scrub's")
    }
    async fn list_failed_batches(&self) -> Result<Vec<BatchRecord>, VtopError> {
        unreachable!("not a question of the scrub's")
    }
    async fn mark_failed(&self, _: &str, _: &str) -> Result<(), VtopError> {
        unreachable!("a scrub does not write")
    }
    async fn mark_verified(&self, _: &str, _: VerificationClass) -> Result<(), VtopError> {
        unreachable!("a scrub does not write")
    }
    async fn mark_source_committed(&self, _: &str) -> Result<(), VtopError> {
        unreachable!("a scrub does not write")
    }
    async fn prune_committed_history(&self, _: &str, _: u32) -> Result<u64, VtopError> {
        unreachable!("a scrub does not write")
    }
    async fn prune_candidates(&self, _: &str, _: u32) -> Result<Vec<BatchRecord>, VtopError> {
        unreachable!("a scrub does not write")
    }
    async fn prune_listed(&self, _: &str, _: &[String]) -> Result<u64, VtopError> {
        unreachable!("a scrub does not write")
    }
}

type Hooked = futures::future::BoxFuture<'static, Result<(), VtopError>>;

/// Runs a hook before each object verification, with its number and the
/// object it is for: what happens beside a run, or an error of the store.
struct Hook {
    inner: Arc<MockBackend>,
    requests: AtomicUsize,
    before: Box<dyn Fn(usize, String) -> Hooked + Send + Sync>,
}

impl Hook {
    fn new(
        inner: Arc<MockBackend>,
        before: impl Fn(usize, String) -> Hooked + Send + Sync + 'static,
    ) -> Self {
        Self {
            inner,
            requests: AtomicUsize::new(0),
            before: Box::new(before),
        }
    }
}

delegate_backend!(
    Hook,
    inner,
    async fn verify_object(
        &self,
        object_uri: &str,
        expected_size: u64,
        expected: Option<ObjectChecksum<'_>>,
    ) -> Result<VerificationResult, VtopError> {
        let request = self.requests.fetch_add(1, Ordering::SeqCst);
        (self.before)(request, object_uri.to_owned()).await?;
        self.inner
            .verify_object(object_uri, expected_size, expected)
            .await
    }
);

/// A manifest from a newer release (#671) is its own finding, not
/// `unauthenticated` - when its bytes are proven to be what this fleet wrote:
/// the row's pinned, immutable version, carrying the self-hash the ledger
/// recorded.
#[tokio::test]
async fn a_pinned_newer_manifest_is_unsupported_not_unauthenticated() {
    let a = archive(1).await;
    let mut rows = a.rows().await;
    let uri = rows[0].record.manifest_uri.clone().unwrap();
    let recorded = rows[0].record.manifest_sha256.clone().unwrap();
    let doc = serde_json::json!({
        "protocol": "VTOP",
        "version": "0.9",
        "batch_id": rows[0].record.batch_id,
        "manifest": {"uri": uri, "sha256": recorded},
        "future_enum": "unrecognized",
    });
    let staged = a.dir.path().join("newer-671.json");
    std::fs::write(&staged, serde_json::to_vec(&doc).unwrap()).unwrap();
    let stored = a.mock.put_manifest(&staged, &uri, None).await.unwrap();
    rows[0].record.manifest_version_id = stored.version_id;
    let report = a.scrub_rows(rows, &opts()).await;
    assert_eq!(report.findings.len(), 1);
    assert_eq!(report.findings[0].result.as_str(), "unsupported_version");
    assert!(
        report.findings[0].detail.contains("claims version 0.9"),
        "{}",
        report.findings[0].detail
    );
}

/// Review of #674: `version` is read before anything is authenticated, so a
/// tamperer who overwrites a manifest with `{"version": "0.9"}` must not turn
/// an integrity finding into "upgrade the scrub". At a key no version pins,
/// the bytes are not proven to be this fleet's: unauthenticated, even when
/// the forgery copies the self-hash the ledger recorded.
#[tokio::test]
async fn an_unpinned_newer_manifest_is_unauthenticated() {
    let a = archive(1).await;
    let mut rows = a.rows().await;
    let uri = rows[0].record.manifest_uri.clone().unwrap();
    let recorded = rows[0].record.manifest_sha256.clone().unwrap();
    for forged in [
        serde_json::json!({"protocol": "VTOP", "version": "0.9"}),
        serde_json::json!({
            "protocol": "VTOP",
            "version": "0.9",
            "batch_id": rows[0].record.batch_id,
            "manifest": {"uri": uri, "sha256": recorded},
        }),
    ] {
        a.overwrite(&uri, &serde_json::to_vec(&forged).unwrap(), true)
            .await;
        rows[0].record.manifest_version_id = None;
        let report = a.scrub_rows(rows.clone(), &opts()).await;
        assert_eq!(report.findings.len(), 1, "{forged}");
        assert_eq!(
            report.findings[0].result.as_str(),
            "unauthenticated",
            "{forged}: {}",
            report.findings[0].detail
        );
    }
}

/// A pin alone is not the proof: the pinned version must also carry the
/// batch id and the self-hash the ledger recorded, or it is not this batch's.
#[tokio::test]
async fn a_pinned_newer_manifest_not_bound_to_the_ledger_is_unauthenticated() {
    let a = archive(1).await;
    let mut rows = a.rows().await;
    let uri = rows[0].record.manifest_uri.clone().unwrap();
    let recorded = rows[0].record.manifest_sha256.clone().unwrap();
    for (batch_id, sha256) in [
        (rows[0].record.batch_id.clone(), "cd".repeat(32)),
        ("another-batch".to_string(), recorded.clone()),
    ] {
        let doc = serde_json::json!({
            "protocol": "VTOP",
            "version": "0.9",
            "batch_id": batch_id,
            "manifest": {"uri": uri, "sha256": sha256},
        });
        let staged = a.dir.path().join("unbound-671.json");
        std::fs::write(&staged, serde_json::to_vec(&doc).unwrap()).unwrap();
        let stored = a.mock.put_manifest(&staged, &uri, None).await.unwrap();
        rows[0].record.manifest_version_id = stored.version_id;
        let report = a.scrub_rows(rows.clone(), &opts()).await;
        assert_eq!(report.findings.len(), 1, "{doc}");
        assert_eq!(
            report.findings[0].result.as_str(),
            "unauthenticated",
            "{doc}: {}",
            report.findings[0].detail
        );
    }
}

/// #671 release B: one archive holding manifests written at 0.3 and, after
/// `manifest.write_version` was switched, at 0.4 scrubs clean, signed or not.
/// A tampered 0.4 manifest is reported like a tampered 0.3 one, and only it.
#[tokio::test]
async fn a_mixed_03_and_04_archive_scrubs_clean_and_a_tampered_04_manifest_is_reported() {
    use vtop_core::manifest::ParsedManifest;
    for signed in [false, true] {
        let env = format!("VTOP_TEST_SCRUB_MIXED_MAC_{}", std::process::id());
        let dir = tempfile::tempdir().unwrap();
        let inputs: Vec<PathBuf> = (0..2)
            .map(|i| write_input(dir.path(), &format!("mixed-{i}.log"), 3))
            .collect();
        let mut cfg = config(dir.path(), &inputs, "mock");
        // Deprecated since the default became 0.4 (#743), still accepted.
        cfg.manifest.write_version = ManifestWriteVersion::V0_3;
        if signed {
            std::env::set_var(&env, "7c".repeat(32));
            cfg.manifest_mac_key_env = Some(env.clone());
        }
        let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        std::env::remove_var(&env);
        let mock = Arc::new(MockBackend::new());
        engine.backend = mock.clone();
        assert_eq!(
            engine.config.manifest.write_version,
            ManifestWriteVersion::V0_3
        );
        let first = engine.process_once(SourceType::File).await.unwrap();
        assert!(first.iter().all(|o| o.committed), "{first:?}");
        for input in &inputs {
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(input)
                .unwrap();
            writeln!(f, "appended after the switch").unwrap();
        }
        engine.config.manifest.write_version = ManifestWriteVersion::V0_4;
        let second = engine.process_once(SourceType::File).await.unwrap();
        assert_eq!(second.len(), 2, "{second:?}");
        assert!(second.iter().all(|o| o.committed), "{second:?}");
        let a = Archive { dir, engine, mock };

        let ledger = a.ledger().await;
        assert_eq!(ledger.len(), 4);
        let mut by_version = std::collections::BTreeMap::<String, Vec<BatchRecord>>::new();
        for row in &ledger {
            let bytes = a
                .mock
                .get_manifest_pinned(
                    row.manifest_uri.as_deref().unwrap(),
                    row.manifest_version_id.as_deref().unwrap(),
                    1 << 20,
                )
                .await
                .unwrap();
            let parsed = ParsedManifest::from_slice(&bytes).unwrap();
            assert_eq!(parsed.fields().manifest.mac.is_some(), signed);
            by_version
                .entry(parsed.fields().version.clone())
                .or_default()
                .push(row.clone());
        }
        assert_eq!(
            by_version
                .iter()
                .map(|(v, r)| (v.as_str(), r.len()))
                .collect::<Vec<_>>(),
            vec![("0.3", 2), ("0.4", 2)],
            "a mixed archive"
        );
        let report = a.scrub(&opts()).await;
        assert!(report.passed, "signed={signed}: {report:#?}");
        assert_eq!(count(&report, ScrubResult::Ok), 4, "{report:#?}");

        // Tamper with one 0.4 manifest at its (unpinned) key: an edited
        // field without the key, or a well-formed wrong MAC with it.
        let victim = &by_version["0.4"][0];
        let uri = victim.manifest_uri.as_deref().unwrap();
        let stored = a
            .mock
            .get_manifest_pinned(uri, victim.manifest_version_id.as_deref().unwrap(), 1 << 20)
            .await
            .unwrap();
        let mut doc: serde_json::Value = serde_json::from_slice(&stored).unwrap();
        if signed {
            doc["manifest"]["mac"] = serde_json::json!("00".repeat(32));
        } else {
            doc["verification_plan"]["method"] = serde_json::json!("store_checksum");
        }
        a.overwrite(uri, &serde_json::to_vec_pretty(&doc).unwrap(), true)
            .await;
        let rows: Vec<ScrubRow> = a
            .rows()
            .await
            .into_iter()
            .map(|mut row| {
                row.record.manifest_version_id = None;
                row
            })
            .collect();
        let report = a.scrub_rows(rows, &opts()).await;
        assert_eq!(
            findings(&report),
            vec![(victim.batch_id.clone(), ScrubResult::Unauthenticated)],
            "signed={signed}: {report:#?}"
        );
        assert_eq!(count(&report, ScrubResult::Ok), 3, "{report:#?}");
    }
}

// ---- #685: manifest MAC key rotation -----------------------------------------

/// Key files for the rotation tests, outside the archive: `q3` (`3c` x 32,
/// the key the fleet signed with before key ids) and `q4` (`4d` x 32).
const Q3_HEX: &str = "3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c3c";
const Q4_HEX: &str = "4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d4d";

/// A `manifest.mac` over key files in `dir`: `keys` as (id, legacy).
fn keyring_config(
    dir: &Path,
    active: &str,
    keys: &[(&str, bool)],
    retired: &[&str],
) -> vtop_core::config::ManifestMacConfig {
    use vtop_core::config::{ManifestKeyConfig, ManifestMacConfig};
    let key_dir = dir.join("keys");
    std::fs::create_dir_all(&key_dir).unwrap();
    for (id, hex) in [("q3", Q3_HEX), ("q4", Q4_HEX)] {
        let path = key_dir.join(id);
        std::fs::write(&path, format!("{hex}\n")).unwrap();
        // Owner-only, as the engine requires of a key file (#733).
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        }
    }
    ManifestMacConfig {
        active: active.into(),
        keys: keys
            .iter()
            .map(|(id, legacy)| ManifestKeyConfig {
                id: (*id).into(),
                env: None,
                file: Some(key_dir.join(id).to_string_lossy().into_owned()),
                legacy: *legacy,
            })
            .collect(),
        retired: retired.iter().map(|r| r.to_string()).collect(),
    }
}

/// An engine over the archive's ledger and mock store, recovered (so the
/// file source resumes after what is committed) and ready to scrub.
async fn engine_over(mock: &Arc<MockBackend>, cfg: VtopConfig) -> Engine {
    let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
        .await
        .unwrap();
    engine.backend = mock.clone();
    engine.recover().await.unwrap();
    engine
}

fn append(inputs: &[PathBuf], line: &str) {
    for input in inputs {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(input)
            .unwrap();
        writeln!(f, "{line}").unwrap();
    }
}

/// The key id each committed batch's pinned manifest names, by batch id.
async fn key_ids(engine: &Engine, mock: &MockBackend) -> Vec<Option<String>> {
    let mut rows = engine.store.list_batches().await.unwrap();
    rows.sort_by(|a, b| a.batch_id.cmp(&b.batch_id));
    let mut ids = Vec::new();
    for row in rows {
        let bytes = mock
            .get_manifest_pinned(
                row.manifest_uri.as_deref().unwrap(),
                row.manifest_version_id.as_deref().unwrap(),
                1 << 20,
            )
            .await
            .unwrap();
        ids.push(
            vtop_core::manifest::ParsedManifest::from_slice(&bytes)
                .unwrap()
                .fields()
                .manifest
                .mac_key_id
                .clone(),
        );
    }
    ids
}

/// #685, the rotation procedure end to end, as the operate page documents
/// it. A fleet signing with `manifest_mac_key_env` (0.3, no key id) moves to
/// a keyring holding its key as `q3` (legacy) and a new `q4`, verify-only;
/// then switches the active key to `q4`; then scrubs. Every manifest, from
/// every phase, verifies with the key it names, and the scrub counts them by
/// key. Afterwards: a keyring that dropped `q3` reports its manifests as
/// unauthenticated naming the key (never mismatched or corrupt), and one
/// that retired `q3` says "retired".
#[tokio::test]
async fn a_key_rotation_verify_only_then_switch_then_scrub_keeps_every_manifest_verified() {
    use vtop_core::manifest::KeyResult;
    let dir = tempfile::tempdir().unwrap();
    let inputs: Vec<PathBuf> = (0..2)
        .map(|i| write_input(dir.path(), &format!("rotate-{i}.log"), 2))
        .collect();
    let mock = Arc::new(MockBackend::new());

    // Phase 0: before key ids. One key, from manifest_mac_key_env.
    let env = format!("VTOP_TEST_ROTATION_MAC_{}", std::process::id());
    std::env::set_var(&env, Q3_HEX);
    // Written as 0.3, as a fleet before key ids did: the keyring below must
    // read what the legacy writer wrote, not only the 0.4 default (#743).
    let mut cfg = config(dir.path(), &inputs, "mock");
    cfg.manifest_mac_key_env = Some(env.clone());
    cfg.manifest.write_version = ManifestWriteVersion::V0_3;
    let mut engine = engine_over(&mock, cfg).await;
    std::env::remove_var(&env);
    let out = engine.process_once(SourceType::File).await.unwrap();
    assert!(out.len() == 2 && out.iter().all(|o| o.committed), "{out:?}");
    drop(engine);

    // Step 1: the keyring, with the new key verify-only. The old key is
    // active (and legacy, for the manifests that name no id).
    let mut cfg = config(dir.path(), &inputs, "mock");
    cfg.manifest.write_version = ManifestWriteVersion::V0_4;
    cfg.manifest.mac = Some(keyring_config(
        dir.path(),
        "q3",
        &[("q3", true), ("q4", false)],
        &[],
    ));
    let mut engine = engine_over(&mock, cfg).await;
    append(&inputs, "written after q4 was added verify-only");
    let out = engine.process_once(SourceType::File).await.unwrap();
    assert!(out.len() == 2 && out.iter().all(|o| o.committed), "{out:?}");
    drop(engine);

    // Step 3: switch the active key.
    let mut cfg = config(dir.path(), &inputs, "mock");
    cfg.manifest.write_version = ManifestWriteVersion::V0_4;
    cfg.manifest.mac = Some(keyring_config(
        dir.path(),
        "q4",
        &[("q3", true), ("q4", false)],
        &[],
    ));
    let mut engine = engine_over(&mock, cfg).await;
    append(&inputs, "written after the switch");
    let out = engine.process_once(SourceType::File).await.unwrap();
    assert!(out.len() == 2 && out.iter().all(|o| o.committed), "{out:?}");

    let mut ids = key_ids(&engine, &mock).await;
    ids.sort();
    assert_eq!(
        ids,
        [
            None,
            None,
            Some("q3".into()),
            Some("q3".into()),
            Some("q4".into()),
            Some("q4".into())
        ],
        "two manifests per phase, each naming the key that signed it"
    );

    // Step 4: scrub. Everything verifies; the counts say by which key.
    let report = engine
        .scrub(
            scrub::committed_rows(engine.store.list_batches().await.unwrap(), vec![]),
            &opts(),
        )
        .await
        .unwrap();
    assert!(report.passed, "{report:#?}");
    assert_eq!(count(&report, ScrubResult::Ok), 6);
    assert_eq!(
        report.manifest_keys,
        [("q3".to_string(), 4), ("q4".to_string(), 2)].into(),
        "the legacy key verified the four manifests before the switch"
    );
    let text = report.lines().join("\n");
    assert!(
        text.contains("manifests authenticated by key: q3=4 q4=2"),
        "{text}"
    );
    let prom = report.prometheus_text(None, 1000);
    for series in [
        "vtop_scrub_manifest_keys_total{key_id=\"q3\"} 4\n",
        "vtop_scrub_manifest_keys_total{key_id=\"q4\"} 2\n",
    ] {
        assert!(prom.contains(series), "{series}: {prom}");
    }
    // Carried across runs like the per-result counter.
    let again = report.prometheus_text(Some(&prom), 2000);
    assert!(
        again.contains("vtop_scrub_manifest_keys_total{key_id=\"q3\"} 8\n"),
        "{again}"
    );
    drop(engine);

    // Afterwards, the two ways to lose the old key. Dropped: its manifests
    // name a key this keyring does not hold. Retired: they name a withdrawn
    // key. Either way unauthenticated, named, and never mismatched.
    for (retired, needle, result) in [
        (&[][..], "not in this keyring", KeyResult::UnknownKey),
        (&["q3"][..], "retired", KeyResult::RetiredKey),
    ] {
        let mut cfg = config(dir.path(), &inputs, "mock");
        cfg.manifest.write_version = ManifestWriteVersion::V0_4;
        cfg.manifest.mac = Some(keyring_config(dir.path(), "q4", &[("q4", false)], retired));
        let engine = engine_over(&mock, cfg).await;
        let rows = scrub::committed_rows(engine.store.list_batches().await.unwrap(), vec![]);
        // The engine's keyring stays inside it; the same config resolves
        // the same keys for the per-batch check.
        let keyring = engine.config.resolve_manifest_keyring().unwrap();
        let mut checked = Vec::new();
        for row in &rows {
            checked.push(
                scrub::check_stored_batch(engine.backend.as_ref(), &keyring, &row.record).await,
            );
        }
        let report = engine.scrub(rows, &opts()).await.unwrap();
        assert_eq!(count(&report, ScrubResult::Ok), 2, "{report:#?}");
        assert_eq!(
            count(&report, ScrubResult::Unauthenticated),
            4,
            "{report:#?}"
        );
        assert_eq!(count(&report, ScrubResult::Mismatched), 0);
        assert_eq!(report.manifest_keys, [("q4".to_string(), 2)].into());
        let details: Vec<&str> = report.findings.iter().map(|f| f.detail.as_str()).collect();
        assert_eq!(
            details
                .iter()
                .filter(|d| d.contains(needle) && d.contains("key id \"q3\""))
                .count(),
            2,
            "{details:#?}"
        );
        assert_eq!(
            details
                .iter()
                .filter(|d| d.contains("names no key id"))
                .count(),
            2,
            "the manifests from before key ids have no legacy key now: {details:#?}"
        );
        for detail in &details {
            assert!(detail.contains("unauthenticated"), "{detail}");
            let lower = detail.to_ascii_lowercase();
            assert!(
                !lower.contains("corrupt") && !lower.contains("tamper"),
                "{detail}"
            );
            assert!(
                !detail.contains(Q3_HEX) && !detail.contains(Q4_HEX),
                "{detail}"
            );
        }
        let mut seen: Vec<(String, KeyResult)> = checked
            .iter()
            .filter_map(|c| c.key.clone())
            .map(|k| (k.key_id, k.result))
            .collect();
        seen.sort();
        let label = if result == KeyResult::RetiredKey {
            "q3"
        } else {
            "other"
        };
        let mut want = vec![
            ("none".to_string(), KeyResult::UnknownKey),
            ("none".to_string(), KeyResult::UnknownKey),
            (label.to_string(), result),
            (label.to_string(), result),
            ("q4".to_string(), KeyResult::Ok),
            ("q4".to_string(), KeyResult::Ok),
        ];
        want.sort();
        assert_eq!(seen, want, "the check says which key, by bounded label");
    }
}

/// Review of #703: an engine still on `manifest_mac_key_env` during a
/// rotation's rollout reads what keyring engines write with the same key.
/// The shorthand holds one key and ignores the id, as v0.8.0 does, so the
/// runbook's step 1 holds: an engine not yet moved to the keyring keeps
/// verifying. A different single key still fails, and `verify-manifest`
/// keeps its single-key wording.
#[tokio::test]
async fn the_single_key_setting_verifies_a_keyring_manifest_signed_with_its_key() {
    let dir = tempfile::tempdir().unwrap();
    let inputs = vec![write_input(dir.path(), "shorthand.log", 2)];
    let mock = Arc::new(MockBackend::new());
    let mut cfg = config(dir.path(), &inputs, "mock");
    cfg.manifest.write_version = ManifestWriteVersion::V0_4;
    cfg.manifest.mac = Some(keyring_config(
        dir.path(),
        "q3",
        &[("q3", true), ("q4", false)],
        &[],
    ));
    let mut engine = engine_over(&mock, cfg).await;
    let out = engine.process_once(SourceType::File).await.unwrap();
    assert!(out.len() == 1 && out[0].committed, "{out:?}");
    assert_eq!(key_ids(&engine, &mock).await, [Some("q3".to_string())]);
    drop(engine);

    for (hex, passes) in [(Q3_HEX, true), (Q4_HEX, false)] {
        let env = format!("VTOP_TEST_SHORTHAND_READS_{}_{passes}", std::process::id());
        std::env::set_var(&env, hex);
        let mut cfg = config(dir.path(), &inputs, "mock");
        cfg.manifest_mac_key_env = Some(env.clone());
        let engine = engine_over(&mock, cfg).await;
        let keyring = engine.config.resolve_manifest_keyring().unwrap();
        std::env::remove_var(&env);
        let rows = scrub::committed_rows(engine.store.list_batches().await.unwrap(), vec![]);
        let muri = rows[0].record.manifest_uri.clone().unwrap();
        let report = engine.scrub(rows, &opts()).await.unwrap();
        assert_eq!(report.passed, passes, "{report:#?}");
        let verify = vtop_cli::commands::verify_manifest_deep(
            engine.store.as_ref(),
            engine.backend.as_ref(),
            &muri,
            &keyring,
        )
        .await
        .unwrap();
        let line = verify
            .lines
            .iter()
            .find(|l| l.starts_with("authentication"))
            .unwrap()
            .clone();
        if passes {
            assert_eq!(report.manifest_keys, [("none".to_string(), 1)].into());
            assert!(line.ends_with(": OK (keyed BLAKE3)"), "{line}");
        } else {
            assert_eq!(count(&report, ScrubResult::Unauthenticated), 1);
            assert!(
                report.findings[0].detail.contains("key id \"q3\""),
                "{}",
                report.findings[0].detail
            );
            assert!(
                line.ends_with(": FAILED (MAC missing or invalid)"),
                "{line}"
            );
        }
    }
}

// ---- #671 release B: verification receipts -----------------------------------

use vtop_cli::scrub::ReceiptResult;
use vtop_core::manifest::{ManifestKeyring, ParsedReceipt, ReceiptBuilder};
use vtop_core::partitioning::receipt_uri;

/// An archive of `n` batches written with `manifest.verification_receipts`.
async fn receipted_archive(n: usize, mac_env: Option<&str>) -> Archive {
    let dir = tempfile::tempdir().unwrap();
    let inputs: Vec<PathBuf> = (0..n)
        .map(|i| write_input(dir.path(), &format!("receipt-{i}.log"), 3 + i))
        .collect();
    let mut cfg = config(dir.path(), &inputs, "mock");
    cfg.manifest_mac_key_env = mac_env.map(str::to_owned);
    cfg.manifest.verification_receipts = true;
    let mut engine = Engine::new(cfg, StreamsConfig { streams: vec![] })
        .await
        .unwrap();
    let mock = Arc::new(MockBackend::new());
    engine.backend = mock.clone();
    let outcomes = engine.process_once(SourceType::File).await.unwrap();
    assert_eq!(outcomes.len(), n);
    assert!(outcomes.iter().all(|o| o.committed), "{outcomes:?}");
    Archive { dir, engine, mock }
}

fn with_receipts(require: bool) -> ScrubOptions {
    ScrubOptions {
        check_receipts: true,
        require_receipts: require,
        ..ScrubOptions::default()
    }
}

fn receipt_count(report: &ScrubReport, result: ReceiptResult) -> u64 {
    report.receipts.get(result.as_str()).copied().unwrap_or(0)
}

/// Receipt findings as `(batch_id, result)`.
fn receipt_findings(report: &ScrubReport) -> Vec<(String, ReceiptResult)> {
    report
        .findings
        .iter()
        .filter_map(|f| f.receipt.map(|r| (f.batch_id.clone(), r)))
        .collect()
}

impl Archive {
    fn receipt_uri_of(&self, row: &BatchRecord) -> String {
        receipt_uri(row.manifest_uri.as_deref().unwrap()).unwrap()
    }

    async fn stored_receipt(&self, row: &BatchRecord) -> Vec<u8> {
        self.mock
            .get_object_bounded(&self.receipt_uri_of(row), 1 << 16)
            .await
            .unwrap()
    }

    /// A receipt for `row` built from its stored one with `edit` applied,
    /// signed with `keyring`: well formed, hashed and (with a key) MAC'd.
    async fn rebuilt_receipt(
        &self,
        row: &BatchRecord,
        keyring: &ManifestKeyring,
        edit: impl FnOnce(&mut ReceiptBuilder),
    ) -> Vec<u8> {
        let stored = ParsedReceipt::from_slice(&self.stored_receipt(row).await).unwrap();
        let r = stored.fields();
        let mut b = ReceiptBuilder {
            batch_id: r.batch_id.clone(),
            manifest_uri: r.manifest.uri.clone(),
            manifest_sha256: r.manifest.sha256.clone(),
            manifest_version_id: r.manifest.version_id.clone(),
            object_uri: r.object.uri.clone(),
            object_size_bytes: r.object.size_bytes,
            object_checksum_algorithm: r.object.checksum_algorithm.clone(),
            object_checksum: r.object.checksum.clone(),
            object_version_id: r.object.version_id.clone(),
            class: r.verification.class.clone(),
            method: r.verification.method.clone(),
            verified_at: r.verified_at.clone(),
            verified_by: r.verified_by.clone(),
            origin: r.origin.clone(),
        };
        edit(&mut b);
        b.build_signed(keyring).unwrap().bytes().to_vec()
    }
}

#[tokio::test]
async fn a_receipted_archive_scrubs_clean_with_every_receipt_ok() {
    let a = receipted_archive(3, None).await;
    let report = a.scrub(&with_receipts(true)).await;
    assert!(report.passed, "{report:#?}");
    assert_eq!(receipt_count(&report, ReceiptResult::Ok), 3, "{report:#?}");
    assert!(report.lines().iter().any(|l| l.starts_with("receipts: ")));
    // Without the check, nothing about receipts is read or reported.
    let report = a.scrub(&opts()).await;
    assert!(report.receipts.is_empty(), "{report:#?}");
}

/// D8: a missing receipt is reported; it fails the scrub only under
/// `--require-receipts`.
#[tokio::test]
async fn a_missing_receipt_is_reported_and_is_a_finding_only_when_required() {
    let a = receipted_archive(2, None).await;
    let ledger = a.ledger().await;
    let victim = &ledger[1];
    a.mock
        .delete_object(&a.receipt_uri_of(victim))
        .await
        .unwrap();

    let report = a.scrub(&with_receipts(false)).await;
    assert!(
        report.passed,
        "missing is not a finding by default: {report:#?}"
    );
    assert_eq!(receipt_count(&report, ReceiptResult::Missing), 1);
    assert_eq!(receipt_count(&report, ReceiptResult::Ok), 1);

    let report = a.scrub(&with_receipts(true)).await;
    assert!(!report.passed);
    assert_eq!(
        receipt_findings(&report),
        vec![(victim.batch_id.clone(), ReceiptResult::Missing)]
    );
    let finding = &report.findings[0];
    assert!(
        finding.detail.contains(&a.receipt_uri_of(victim)),
        "{finding:?}"
    );
    assert_eq!(
        finding.result,
        ScrubResult::Ok,
        "the content itself is fine"
    );
    let line = report
        .lines()
        .into_iter()
        .find(|l| l.starts_with("FAIL receipt missing"))
        .unwrap();
    assert!(line.contains(&victim.batch_id), "{line}");
}

/// Batches archived before receipts were enabled have none; that backlog
/// does not fail a scrub unless `--require-receipts` asks for it.
#[tokio::test]
async fn a_pre_opt_in_backlog_does_not_fail_the_scrub_by_default() {
    let a = archive(3).await;
    let report = a.scrub(&with_receipts(false)).await;
    assert!(report.passed, "{report:#?}");
    assert_eq!(receipt_count(&report, ReceiptResult::Missing), 3);
    let report = a.scrub(&with_receipts(true)).await;
    assert!(!report.passed);
    assert_eq!(receipt_findings(&report).len(), 3);
}

/// Each kind of damage is reported with its own result, naming the batch,
/// and nothing else is: a receipt edited in place (its hash fails), one
/// bound to another manifest digest or another batch, and one whose class
/// disagrees with the ledger.
#[tokio::test]
async fn a_tampered_or_rebound_receipt_is_reported() {
    let a = receipted_archive(3, None).await;
    let ledger = a.ledger().await;
    let none = ManifestKeyring::default();

    // Edited in place: the method changed, the hash left as it was.
    let mut doc: serde_json::Value =
        serde_json::from_slice(&a.stored_receipt(&ledger[0]).await).unwrap();
    doc["verification"]["method"] = serde_json::json!("store_checksum");
    a.overwrite(
        &a.receipt_uri_of(&ledger[0]),
        &serde_json::to_vec_pretty(&doc).unwrap(),
        true,
    )
    .await;
    // Well formed and hashed, but naming another batch's manifest digest.
    let other_digest = ledger[2].manifest_sha256.clone().unwrap();
    let rebound = a
        .rebuilt_receipt(&ledger[1], &none, |b| b.manifest_sha256 = other_digest)
        .await;
    a.overwrite(&a.receipt_uri_of(&ledger[1]), &rebound, true)
        .await;
    // Well formed, its class is not the one the ledger recorded.
    let reclassed = a
        .rebuilt_receipt(&ledger[2], &none, |b| b.class = "size_only".into())
        .await;
    a.overwrite(&a.receipt_uri_of(&ledger[2]), &reclassed, true)
        .await;

    let report = a.scrub(&with_receipts(false)).await;
    assert!(!report.passed);
    assert_eq!(
        receipt_findings(&report),
        vec![
            (ledger[0].batch_id.clone(), ReceiptResult::Invalid),
            (ledger[1].batch_id.clone(), ReceiptResult::Mismatched),
            (ledger[2].batch_id.clone(), ReceiptResult::Mismatched),
        ],
        "{report:#?}"
    );
    assert_eq!(count(&report, ScrubResult::Ok), 3, "content is intact");
    let details: Vec<&str> = report.findings.iter().map(|f| f.detail.as_str()).collect();
    assert!(details[0].contains("does not authenticate"), "{details:?}");
    assert!(details[1].contains("manifest digest"), "{details:?}");
    assert!(details[2].contains("class"), "{details:?}");

    // Batch 0's genuine receipt copied to batch 1's key: another batch's.
    let copied = a.rebuilt_receipt(&ledger[0], &none, |_| {}).await;
    a.overwrite(&a.receipt_uri_of(&ledger[1]), &copied, true)
        .await;
    let report = a.scrub(&with_receipts(false)).await;
    assert!(receipt_findings(&report)
        .contains(&(ledger[1].batch_id.clone(), ReceiptResult::Mismatched)));
}

/// With a key configured, a receipt forged without the MAC fails, even with
/// a correct unkeyed hash; one signed by a key this scrub does not hold is
/// unauthenticated, not invalid (#685: unknown is never corrupt).
#[tokio::test]
async fn a_forged_or_foreign_key_receipt_is_reported_by_its_kind() {
    let env = format!("VTOP_TEST_SCRUB_RECEIPT_MAC_{}", std::process::id());
    std::env::set_var(&env, "5a".repeat(32));
    let a = receipted_archive(2, Some(&env)).await;
    std::env::remove_var(&env);
    let report = a.scrub(&with_receipts(true)).await;
    assert!(report.passed, "signed receipts verify: {report:#?}");
    let ledger = a.ledger().await;

    let forged = a
        .rebuilt_receipt(&ledger[0], &ManifestKeyring::default(), |_| {})
        .await;
    a.overwrite(&a.receipt_uri_of(&ledger[0]), &forged, true)
        .await;
    let foreign = ManifestKeyring::new(
        "elsewhere",
        vec![vtop_core::manifest::KeyringKey {
            id: "elsewhere".into(),
            key: vtop_core::manifest::ManifestMacKey::from_hex(&"9e".repeat(32)).unwrap(),
            source: vtop_core::manifest::KeySourceKind::Env,
            legacy: false,
        }],
        Vec::new(),
    )
    .unwrap();
    let signed_elsewhere = a.rebuilt_receipt(&ledger[1], &foreign, |_| {}).await;
    a.overwrite(&a.receipt_uri_of(&ledger[1]), &signed_elsewhere, true)
        .await;

    let report = a.scrub(&with_receipts(false)).await;
    assert_eq!(
        receipt_findings(&report),
        vec![
            (ledger[0].batch_id.clone(), ReceiptResult::Invalid),
            (ledger[1].batch_id.clone(), ReceiptResult::Unauthenticated),
        ],
        "{report:#?}"
    );
    assert!(report.findings[0].detail.contains("MAC"), "{report:#?}");
    assert!(
        report.findings[1].detail.contains("elsewhere"),
        "{report:#?}"
    );
}

/// The command: receipts are checked when the config enables them or
/// `--require-receipts` is given, and counted in the metrics file.
#[tokio::test]
async fn the_command_checks_receipts_and_require_receipts_fails_on_a_missing_one() {
    let dir = tempfile::tempdir().unwrap();
    let inputs = vec![
        write_input(dir.path(), "a.log", 3),
        write_input(dir.path(), "b.log", 4),
    ];
    let mut cfg = config(dir.path(), &inputs, "localfs");
    cfg.upload.local_path = Some(dir.path().join("store").to_string_lossy().into_owned());
    cfg.manifest.verification_receipts = true;
    let config_path = dir.path().join("config.yaml");
    std::fs::write(&config_path, serde_yaml::to_string(&cfg).unwrap()).unwrap();
    {
        let mut engine = Engine::new(cfg.clone(), StreamsConfig { streams: vec![] })
            .await
            .unwrap();
        let done = engine.process_once(SourceType::File).await.unwrap();
        assert!(done.iter().all(|o| o.committed) && done.len() == 2);
    }
    let metrics = dir.path().join("scrub.prom");
    let run = |require: bool| {
        let mut args = vec![
            "vtopctl",
            "scrub",
            "--config",
            config_path.to_str().unwrap(),
            "--metrics-file",
            metrics.to_str().unwrap(),
        ];
        if require {
            args.push("--require-receipts");
        }
        let cli = vtop_cli::commands::Cli::try_parse_from(args).unwrap();
        // On the heap: with the receipt check, the debug build's command
        // future outgrows a test thread's 2 MiB stack.
        Box::pin(vtop_cli::commands::dispatch(cli))
    };
    assert_eq!(run(true).await, 0, "every receipt is there");
    let text = std::fs::read_to_string(&metrics).unwrap();
    assert!(
        text.contains("vtop_scrub_receipts_total{result=\"ok\"} 2"),
        "{text}"
    );

    // Delete one receipt on disk.
    let mut stack = vec![dir.path().join("store")];
    let mut removed = 0;
    while let Some(d) = stack.pop() {
        for e in std::fs::read_dir(&d).unwrap() {
            let p = e.unwrap().path();
            if p.is_dir() {
                stack.push(p);
            } else if removed == 0 && p.to_string_lossy().ends_with(".receipt.json") {
                std::fs::remove_file(&p).unwrap();
                removed += 1;
            }
        }
    }
    assert_eq!(removed, 1);
    assert_eq!(run(false).await, 0, "missing is reported, not a finding");
    let text = std::fs::read_to_string(&metrics).unwrap();
    assert!(
        text.contains("vtop_scrub_receipts_total{result=\"missing\"} 1"),
        "{text}"
    );
    assert!(
        text.contains("vtop_scrub_receipts_total{result=\"ok\"} 3"),
        "carried across runs: {text}"
    );
    assert_eq!(run(true).await, 1, "--require-receipts fails on it");
    let text = std::fs::read_to_string(&metrics).unwrap();
    assert_eq!(metric_value(&text, "vtop_scrub_last_run_findings"), 1.0);
}

/// Review of #711: the ledger pinned the manifest's version, and a receipt
/// that names none is not bound to it.
#[tokio::test]
async fn a_receipt_without_the_pinned_manifest_version_is_mismatched() {
    let a = receipted_archive(1, None).await;
    let ledger = a.ledger().await;
    assert!(
        ledger[0].manifest_version_id.is_some(),
        "the mock pins versions"
    );
    let unpinned = a
        .rebuilt_receipt(&ledger[0], &ManifestKeyring::default(), |b| {
            b.manifest_version_id = None
        })
        .await;
    a.overwrite(&a.receipt_uri_of(&ledger[0]), &unpinned, true)
        .await;
    let report = a.scrub(&with_receipts(false)).await;
    assert_eq!(
        receipt_findings(&report),
        vec![(ledger[0].batch_id.clone(), ReceiptResult::Mismatched)],
        "{report:#?}"
    );
    assert!(report.findings[0].detail.contains("version"), "{report:#?}");
}

/// Review of #711: a finding quotes strings read from the stored receipt,
/// which anyone who can write the bucket can set when no key is configured:
/// they are cut short and stripped of URL query strings, and the finding
/// says what to do.
#[tokio::test]
async fn a_receipt_finding_quotes_stored_strings_bounded_and_redacted() {
    let a = receipted_archive(1, None).await;
    let ledger = a.ledger().await;
    let hostile = format!(
        "https://store.example/x?X-Amz-Signature=deadbeef{}",
        "y".repeat(10_000)
    );
    let forged = a
        .rebuilt_receipt(&ledger[0], &ManifestKeyring::default(), |b| {
            b.batch_id = hostile.clone()
        })
        .await;
    a.overwrite(&a.receipt_uri_of(&ledger[0]), &forged, true)
        .await;
    let report = a.scrub(&with_receipts(false)).await;
    assert_eq!(
        receipt_findings(&report),
        vec![(ledger[0].batch_id.clone(), ReceiptResult::Mismatched)]
    );
    let detail = &report.findings[0].detail;
    assert!(!detail.contains("X-Amz-Signature"), "{detail}");
    assert!(detail.len() < 2_000, "bounded: {} bytes", detail.len());
    assert!(
        detail.contains("not this batch's as the ledger recorded it"),
        "what to do: {detail}"
    );
}

// ---- encryption at rest: every read of a manifest or receipt judges it ------

/// Review of the encryption-at-rest change: an object `verify_object` judges
/// was the only thing the scrub and recovery re-check looked at, so a batch
/// whose object is encrypted and whose manifest is not (a re-encrypted data
/// object, a store that dropped the header on the manifest) scrubbed clean.
/// `check_stored_batch` is recovery's re-check too.
#[tokio::test]
async fn a_manifest_the_store_reports_unencrypted_is_a_finding_though_its_object_is_fine() {
    let a = archive(2).await;
    let report = a.scrub(&opts()).await;
    assert!(
        report.passed,
        "an archive nothing asked to encrypt: {report:#?}"
    );

    a.mock.set_unencrypted_suffix(Some(".manifest.json"), false);
    let report = a.scrub(&opts()).await;
    assert!(!report.passed, "{report:#?}");
    let ledger = a.ledger().await;
    assert_eq!(
        findings(&report),
        ledger
            .iter()
            .map(|r| (r.batch_id.clone(), ScrubResult::Mismatched))
            .collect::<Vec<_>>(),
        "{report:#?}"
    );
    for f in &report.findings {
        assert!(
            f.detail.contains("encryption at rest missing") && f.detail.contains("manifest"),
            "{}",
            f.detail
        );
    }

    // Recovery's re-check is the same function.
    let keyring = a.engine.config.resolve_manifest_keyring().unwrap();
    let check = scrub::check_stored_batch(a.engine.backend.as_ref(), &keyring, &ledger[0]).await;
    assert_eq!(check.result, ScrubResult::Mismatched, "{}", check.detail);
}

/// The same bytes at the manifest's current key, stored without the
/// encryption: the version the ledger pinned is fine, the key a reader
/// fetches is not.
#[tokio::test]
async fn an_identical_manifest_at_its_current_key_stored_unencrypted_is_a_finding() {
    let a = archive(1).await;
    a.mock.set_unencrypted_suffix(Some(".manifest.json"), true);
    let report = a.scrub(&opts()).await;
    assert!(!report.passed, "{report:#?}");
    assert_eq!(count(&report, ScrubResult::Mismatched), 1, "{report:#?}");
    assert!(
        report.findings[0]
            .detail
            .contains("the current key of manifest")
            && report.findings[0]
                .detail
                .contains("encryption at rest missing"),
        "{}",
        report.findings[0].detail
    );
}

/// `vtopctl verify` reports how the store keeps the manifest and the object
/// when the backend asked for encryption, and fails on one that is not.
#[tokio::test]
async fn verify_says_how_the_manifest_and_object_are_kept_and_fails_on_one_unencrypted() {
    let a = archive(1).await;
    let keyring = a.engine.config.resolve_manifest_keyring().unwrap();
    let muri = a.ledger().await[0].manifest_uri.clone().unwrap();
    let run = || async {
        vtop_cli::commands::verify_manifest_deep(
            a.engine.store.as_ref(),
            a.engine.backend.as_ref(),
            &muri,
            &keyring,
        )
        .await
        .unwrap()
    };
    let plain = run().await;
    assert!(
        !plain.lines.iter().any(|l| l.starts_with("encryption")),
        "nothing asked for, nothing said: {:?}",
        plain.lines
    );
    a.mock.set_unencrypted_suffix(Some(".manifest.json"), false);
    let verify = run().await;
    let line = verify
        .lines
        .iter()
        .find(|l| l.starts_with("encryption"))
        .unwrap_or_else(|| panic!("{:?}", verify.lines));
    assert!(
        line.contains("manifest FAILED") && line.contains("object OK"),
        "{line}"
    );
    assert!(
        verify
            .lines
            .iter()
            .any(|l| l.ends_with(": FAILED") && l.starts_with("verdict")),
        "{:?}",
        verify.lines
    );
}

/// Review of #856: `vtopctl verify --json` printed `passed: false` with every
/// reported check a success when encryption alone failed, because the
/// encryption results reached only the human-readable lines. The JSON names
/// each object, how the store keeps it, and why it failed.
#[tokio::test]
async fn verify_json_names_the_object_kept_unencrypted_and_why() {
    let a = archive(1).await;
    let keyring = a.engine.config.resolve_manifest_keyring().unwrap();
    let muri = a.ledger().await[0].manifest_uri.clone().unwrap();
    let run = || async {
        vtop_cli::commands::verify_manifest_deep(
            a.engine.store.as_ref(),
            a.engine.backend.as_ref(),
            &muri,
            &keyring,
        )
        .await
        .unwrap()
    };
    let plain = run().await;
    assert!(plain.passed, "{:?}", plain.lines);
    let object_uri = plain.json["object_uri"].as_str().unwrap().to_owned();
    assert_eq!(
        plain.json["encryption"],
        serde_json::json!([
            {"target": "manifest", "uri": muri, "state": "not_requested", "reason": null},
            {"target": "object", "uri": object_uri, "state": "not_requested", "reason": null},
        ]),
        "{:#}",
        plain.json
    );

    a.mock.set_unencrypted_suffix(Some(&object_uri), false);
    let verify = run().await;
    assert!(!verify.passed);
    assert_eq!(verify.json["passed"], false);
    let encryption = verify.json["encryption"].as_array().unwrap();
    assert_eq!(encryption.len(), 2, "{:#}", verify.json);
    assert_eq!(encryption[0]["target"], "manifest");
    assert_eq!(encryption[0]["state"], "encrypted");
    assert!(encryption[0]["reason"].is_null(), "{:#}", verify.json);
    assert_eq!(encryption[1]["target"], "object");
    assert_eq!(encryption[1]["uri"], object_uri.as_str());
    assert_eq!(encryption[1]["state"], "violation");
    let reason = encryption[1]["reason"].as_str().unwrap_or_default();
    assert!(
        reason.contains("encryption at rest missing") && reason.contains(&object_uri),
        "{reason}"
    );
}

/// A receipt kept without the encryption is a receipt finding, like one that
/// does not authenticate; the batch's own content is fine.
#[tokio::test]
async fn a_receipt_the_store_reports_unencrypted_is_a_receipt_finding() {
    let a = receipted_archive(1, None).await;
    a.mock.set_unencrypted_suffix(Some(".receipt.json"), false);
    let report = a.scrub(&with_receipts(false)).await;
    let ledger = a.ledger().await;
    assert_eq!(
        receipt_findings(&report),
        vec![(ledger[0].batch_id.clone(), ReceiptResult::Mismatched)],
        "{report:#?}"
    );
    assert!(
        report.findings[0]
            .detail
            .contains("encryption at rest missing"),
        "{}",
        report.findings[0].detail
    );
    assert_eq!(count(&report, ScrubResult::Ok), 1, "content is intact");
}
