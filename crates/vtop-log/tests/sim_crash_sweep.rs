//! Exhaustive deterministic crash, corruption, and fault-injection sweeps
//! over the simulated storage seam. Twins of the real-filesystem tests plus
//! an acknowledgment oracle: every crash-consistent durable state must
//! classify per the frozen startup decision table, keep every Fsync-acked
//! record readable byte-identically below the commit boundary, expose nothing
//! above the boundary, and accept a window-covered history retry
//! idempotently.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use uuid::Uuid;
use vtop_log::env::Env;
use vtop_log::sim::{FaultPlan, SimStorage, TraceEntry, TraceKind};
use vtop_log::{
    ActiveSegment, AppendOutcome, CatalogSegmentState, Durability, FetchedRecord, LogError,
    LogRecord, QuarantineReason, RangeLineage, SegmentConfig, SegmentDescriptor, SegmentReader,
    SegmentSet, StartupCatalog, VtopLogResult, PRODUCER_SEQUENCE_WINDOW,
};

const SEED: u64 = 0x5eed_0093;
const ROOT: &str = "/log";
const BASE_OFFSET: u64 = 40;

fn descriptor() -> SegmentDescriptor {
    SegmentDescriptor {
        segment_id: Uuid::from_u128(1),
        topic: "events.v1".to_owned(),
        topic_epoch: 7,
        lineage: RangeLineage::root(Uuid::from_u128(100)),
        base_offset: BASE_OFFSET,
    }
}

fn config() -> SegmentConfig {
    SegmentConfig {
        max_record_bytes: 1024,
        max_group_bytes: 4096,
        max_segment_bytes: 16 * 1024,
        max_segment_records: 100,
        index_stride: 2,
    }
}

fn record(sequence: u64, value: &[u8]) -> LogRecord {
    LogRecord {
        producer_id: Uuid::from_u128(200),
        producer_epoch: 0,
        sequence,
        timestamp_millis: 1_700_000_000_000 + sequence as i64,
        attributes: 0,
        key: b"key".to_vec(),
        value: value.to_vec(),
    }
}

fn active_path() -> PathBuf {
    Path::new(ROOT).join("sweep.active")
}

struct RunResult {
    appended: Vec<LogRecord>,
    acked_committed: u64,
    completed: bool,
}

/// Drive create -> appends -> optional seal, stopping at the first error.
/// `acked_committed` is the durable frontier acknowledged to producers.
fn run_workload(env: &Env, steps: &[(LogRecord, Durability)], seal: bool) -> RunResult {
    let mut result = RunResult {
        appended: Vec::new(),
        acked_committed: BASE_OFFSET,
        completed: false,
    };
    let mut segment = match ActiveSegment::create_in(env, active_path(), descriptor(), config()) {
        Ok(segment) => segment,
        Err(_) => return result,
    };
    for (record, durability) in steps {
        match segment.append(record.clone(), *durability) {
            Ok(AppendOutcome::Appended { .. }) => {
                result.appended.push(record.clone());
                if matches!(durability, Durability::Fsync) {
                    result.acked_committed = segment.committed_offset();
                }
            }
            Ok(AppendOutcome::Duplicate { .. }) => {
                panic!("workload never retries, so appends cannot be duplicates")
            }
            Err(_) => return result,
        }
    }
    if seal {
        if segment.seal().is_err() {
            return result;
        }
        result.acked_committed = BASE_OFFSET + steps.len() as u64;
    }
    result.completed = true;
    result
}

fn clean_run(steps: &[(LogRecord, Durability)], seal: bool) -> Vec<TraceEntry> {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new("/log"));
    let run = run_workload(&sim.env(SEED), steps, seal);
    assert!(run.completed, "clean run must finish without faults");
    sim.trace()
}

fn durable_file_names(sim: &SimStorage) -> Vec<String> {
    sim.snapshot()
        .files
        .keys()
        .map(|path| {
            path.file_name()
                .expect("sim files have names")
                .to_string_lossy()
                .into_owned()
        })
        .collect()
}

fn discover_read_only(sim: &SimStorage, env: &Env, context: &str) -> StartupCatalog {
    let before = sim.snapshot();
    let first = StartupCatalog::discover_in(env, ROOT).unwrap_or_else(|error| {
        panic!("discovery failed ({context}): {error}");
    });
    assert_eq!(sim.snapshot(), before, "discovery wrote bytes ({context})");
    let second = StartupCatalog::discover_in(env, ROOT).unwrap();
    assert_eq!(second, first, "discovery is unstable ({context})");
    first
}

fn mixed_steps() -> Vec<(LogRecord, Durability)> {
    vec![
        (record(0, b"a"), Durability::Fsync),
        (record(1, b"bb"), Durability::Buffered),
        (record(2, b"ccc"), Durability::Fsync),
        (record(3, b"dddd"), Durability::Buffered),
        (record(4, b"eeeee"), Durability::Buffered),
        (record(5, b"ffffff"), Durability::Fsync),
    ]
}

/// Twin of startup_crash_matrix.rs: crash at every operation boundary of a
/// create -> mixed appends -> seal workload and check the durable file set
/// classifies per the frozen decision table.
#[test]
fn sim_startup_catalog_classifies_every_crash_boundary_durable_state() {
    let steps = vec![
        (record(0, b"first"), Durability::Fsync),
        (record(1, b"second"), Durability::Buffered),
        (record(2, b"third"), Durability::Fsync),
    ];
    let total = clean_run(&steps, true).len();

    for op in 0..total as u64 {
        let context = format!("op={op} seed={SEED:#x}");
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new("/log"));
        let env = sim.env(SEED);
        sim.set_fault(FaultPlan::CrashBefore(op));
        let run = run_workload(&env, &steps, true);
        assert!(sim.has_crashed(), "fault did not trigger ({context})");
        sim.reboot();

        let names = durable_file_names(&sim);
        let has = |suffix: &str| names.iter().any(|name| name == &format!("sweep{suffix}"));
        let catalog = discover_read_only(&sim, &env, &context);
        for quarantined in &catalog.quarantined {
            for reason in &quarantined.reasons {
                assert!(
                    matches!(
                        reason,
                        QuarantineReason::InvalidArtifact(_)
                            | QuarantineReason::IncompleteAtomicWrite
                    ),
                    "unexpected quarantine reason {reason:?} ({context})"
                );
            }
        }
        if has(".segment") {
            assert!(
                !has(".active"),
                "conflicting primaries reachable ({context})"
            );
            assert_eq!(catalog.entries.len(), 1, "{context}");
            assert_eq!(
                catalog.entries[0].state,
                CatalogSegmentState::Sealed,
                "{context}"
            );
            assert!(catalog.quarantined.is_empty(), "{context}");
        } else if has(".active") && has(".commit") {
            assert_eq!(catalog.entries.len(), 1, "{context}");
            assert_eq!(
                catalog.entries[0].state,
                CatalogSegmentState::Active,
                "{context}"
            );
            assert!(
                catalog.entries[0].next_offset >= run.acked_committed,
                "acked records lost ({context})"
            );
            assert!(catalog.quarantined.is_empty(), "{context}");
        } else if has(".active") {
            // Active file before initial commit-marker publication: ambiguous,
            // quarantined, and nothing was acknowledged yet.
            assert!(catalog.entries.is_empty(), "{context}");
            assert_eq!(run.acked_committed, BASE_OFFSET, "{context}");
            assert_eq!(catalog.quarantined.len(), 1, "{context}");
        } else {
            assert!(catalog.entries.is_empty(), "{context}");
            assert_eq!(run.acked_committed, BASE_OFFSET, "{context}");
        }
    }
}

/// Retries are unambiguous only within a producer's bounded sequence window,
/// which its epochs share: a retry below the recovered window floor is rejected
/// fail-closed instead of answering `Duplicate`, so the oracle clamps its
/// full-history retry range to the window. The sweep workloads are far
/// smaller than the window, so every floor here is zero; the clamp keeps the
/// oracle's invariant honest at scale.
fn retry_window_floors(records: &[FetchedRecord]) -> HashMap<(Uuid, u64), u64> {
    let mut floors = HashMap::new();
    for fetched in records {
        let floor = fetched
            .record
            .sequence
            .saturating_sub(PRODUCER_SEQUENCE_WINDOW - 1);
        let entry = floors
            .entry((fetched.record.producer_id, fetched.record.producer_epoch))
            .or_insert(floor);
        *entry = (*entry).max(floor);
    }
    floors
}

fn verify_acknowledgment_oracle(
    sim: &SimStorage,
    env: &Env,
    run: &RunResult,
    steps: &[(LogRecord, Durability)],
    context: &str,
) {
    let catalog = discover_read_only(sim, env, context);
    let acked_any = run.acked_committed > BASE_OFFSET;
    for quarantined in &catalog.quarantined {
        for reason in &quarantined.reasons {
            match reason {
                QuarantineReason::IncompleteAtomicWrite => {}
                // A quarantined primary is reachable only before the first
                // commit-marker publication, when nothing was acknowledged.
                QuarantineReason::InvalidArtifact(_) if !acked_any => {}
                other => panic!("unexpected quarantine reason {other:?} ({context})"),
            }
        }
    }
    if catalog.entries.is_empty() {
        assert!(!acked_any, "acknowledged records disappeared ({context})");
        return;
    }
    assert_eq!(catalog.entries.len(), 1, "{context}");
    let entry = &catalog.entries[0];
    match entry.state {
        CatalogSegmentState::Sealed => {
            let mut reader = SegmentReader::open_in(env, &entry.path)
                .unwrap_or_else(|error| panic!("sealed reader failed ({context}): {error}"));
            assert_eq!(
                reader.manifest().record_count,
                steps.len() as u64,
                "{context}"
            );
            let batch = reader.fetch(BASE_OFFSET, usize::MAX, usize::MAX).unwrap();
            assert_eq!(batch.records.len(), steps.len(), "{context}");
            for (index, fetched) in batch.records.iter().enumerate() {
                assert_eq!(fetched.offset, BASE_OFFSET + index as u64, "{context}");
                assert_eq!(fetched.record, steps[index].0, "{context}");
            }
        }
        CatalogSegmentState::Active => {
            let mut segment = ActiveSegment::recover_in(env, &entry.path)
                .unwrap_or_else(|error| panic!("recovery failed ({context}): {error}"));
            let committed = segment.committed_offset();
            assert!(
                committed >= run.acked_committed,
                "commit boundary regressed below acknowledgments ({context})"
            );
            assert!(
                committed <= BASE_OFFSET + steps.len() as u64,
                "boundary covers records that were never appended ({context})"
            );
            let batch = segment.fetch(BASE_OFFSET, usize::MAX, usize::MAX).unwrap();
            assert_eq!(
                batch.records.len(),
                (committed - BASE_OFFSET) as usize,
                "{context}"
            );
            for (index, fetched) in batch.records.iter().enumerate() {
                assert_eq!(fetched.offset, BASE_OFFSET + index as u64, "{context}");
                assert_eq!(
                    fetched.record, steps[index].0,
                    "visible record differs from what was produced ({context})"
                );
            }
            let floors = retry_window_floors(&batch.records);
            for (index, (record, _)) in steps.iter().enumerate() {
                let offset = BASE_OFFSET + index as u64;
                let floor = floors
                    .get(&(record.producer_id, record.producer_epoch))
                    .copied()
                    .unwrap_or(0);
                if record.sequence < floor {
                    // Evicted from the retry window; only reachable at scale.
                    continue;
                }
                let outcome = segment
                    .append(record.clone(), Durability::Fsync)
                    .unwrap_or_else(|error| panic!("history retry failed ({context}): {error}"));
                if offset < committed {
                    assert_eq!(outcome, AppendOutcome::Duplicate { offset }, "{context}");
                } else {
                    assert_eq!(outcome, AppendOutcome::Appended { offset }, "{context}");
                }
            }
            let replayed = segment.fetch(BASE_OFFSET, usize::MAX, usize::MAX).unwrap();
            assert_eq!(replayed.records.len(), steps.len(), "{context}");
        }
    }
}

/// Crash before every operation and during every write at every byte cut;
/// the acknowledgment oracle must hold in every reachable durable state.
#[test]
fn sim_acknowledgment_oracle_holds_across_every_crash_point_and_byte_cut() {
    let steps = mixed_steps();
    let trace = clean_run(&steps, true);

    for op in 0..trace.len() as u64 {
        let context = format!("crash-before op={op} seed={SEED:#x}");
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new("/log"));
        let env = sim.env(SEED);
        sim.set_fault(FaultPlan::CrashBefore(op));
        let run = run_workload(&env, &steps, true);
        assert!(sim.has_crashed(), "{context}");
        sim.reboot();
        verify_acknowledgment_oracle(&sim, &env, &run, &steps, &context);
    }

    for entry in trace
        .iter()
        .filter(|entry| entry.kind == TraceKind::HandleWrite)
    {
        for cut in 0..=entry.len as usize {
            let context = format!(
                "torn-write op={} cut={cut} path={} seed={SEED:#x}",
                entry.index,
                entry.path.display()
            );
            let sim = SimStorage::new();
            sim.create_dir_all(Path::new("/log"));
            let env = sim.env(SEED);
            sim.set_fault(FaultPlan::CrashDuringWrite {
                op: entry.index,
                byte_cut: cut,
            });
            let run = run_workload(&env, &steps, true);
            assert!(sim.has_crashed(), "{context}");
            sim.reboot();
            verify_acknowledgment_oracle(&sim, &env, &run, &steps, &context);
        }
    }
}

fn descriptor_v2() -> vtop_log::SegmentDescriptorV2 {
    vtop_log::SegmentDescriptorV2 {
        segment_id: Uuid::from_u128(1),
        topic: "events.v1".to_owned(),
        topic_epoch: 7,
        lineage: RangeLineage::root(Uuid::from_u128(100)),
        base_offset: BASE_OFFSET,
        segment_generation: 3,
        creation_node_id: Uuid::from_u128(500),
        creation_fencing_epoch: 1,
    }
}

fn config_v2() -> vtop_log::SegmentConfigV2 {
    vtop_log::SegmentConfigV2 {
        max_record_bytes: 1024,
        max_group_bytes: 4096,
        max_segment_bytes: 16 * 1024,
        max_segment_records: 100,
        index_stride: 2,
        chunk_size: 64 * 1024,
    }
}

fn record_v2(producer: u128, epoch: u64, sequence: u64, value: &[u8]) -> LogRecord {
    LogRecord {
        producer_id: Uuid::from_u128(producer),
        producer_epoch: epoch,
        sequence,
        timestamp_millis: 1_700_000_000_000 + sequence as i64,
        attributes: 0,
        key: b"key".to_vec(),
        value: value.to_vec(),
    }
}

/// Two producers with mixed durability; the second bumps its epoch mid-way.
fn mixed_steps_v2() -> Vec<(LogRecord, Durability)> {
    vec![
        (record_v2(210, 0, 0, b"a"), Durability::Fsync),
        (record_v2(211, 1, 0, b"bb"), Durability::Buffered),
        (record_v2(210, 0, 1, b"ccc"), Durability::Fsync),
        (record_v2(211, 1, 1, b"dddd"), Durability::Buffered),
        (record_v2(211, 2, 0, b"eeeee"), Durability::Buffered),
        (record_v2(211, 2, 1, b"ffffff"), Durability::Fsync),
    ]
}

/// Twin of `run_workload` for the v2 format, sealing via `seal_v2`.
fn run_workload_v2(env: &Env, steps: &[(LogRecord, Durability)], seal: bool) -> RunResult {
    let mut result = RunResult {
        appended: Vec::new(),
        acked_committed: BASE_OFFSET,
        completed: false,
    };
    let mut segment =
        match ActiveSegment::create_v2_in(env, active_path(), descriptor_v2(), config_v2()) {
            Ok(segment) => segment,
            Err(_) => return result,
        };
    for (record, durability) in steps {
        match segment.append(record.clone(), *durability) {
            Ok(AppendOutcome::Appended { .. }) => {
                result.appended.push(record.clone());
                if matches!(durability, Durability::Fsync) {
                    result.acked_committed = segment.committed_offset();
                }
            }
            Ok(AppendOutcome::Duplicate { .. }) => {
                panic!("workload never retries, so appends cannot be duplicates")
            }
            Err(_) => return result,
        }
    }
    if seal {
        if segment.seal_v2(None).is_err() {
            return result;
        }
        result.acked_committed = BASE_OFFSET + steps.len() as u64;
    }
    result.completed = true;
    result
}

fn clean_run_v2(steps: &[(LogRecord, Durability)], seal: bool) -> Vec<TraceEntry> {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new("/log"));
    let run = run_workload_v2(&sim.env(SEED), steps, seal);
    assert!(run.completed, "clean run must finish without faults");
    sim.trace()
}

/// The v1 acknowledgment oracle restated for v2 durable states: sealed via
/// the v2 manifest, active via recovery plus an idempotent full-history
/// retry, whose decision for each record must survive the crash.
fn verify_v2_acknowledgment_oracle(
    sim: &SimStorage,
    env: &Env,
    run: &RunResult,
    steps: &[(LogRecord, Durability)],
    context: &str,
) {
    let catalog = discover_read_only(sim, env, context);
    let acked_any = run.acked_committed > BASE_OFFSET;
    for quarantined in &catalog.quarantined {
        for reason in &quarantined.reasons {
            match reason {
                QuarantineReason::IncompleteAtomicWrite => {}
                QuarantineReason::InvalidArtifact(_) if !acked_any => {}
                other => panic!("unexpected quarantine reason {other:?} ({context})"),
            }
        }
    }
    if catalog.entries.is_empty() {
        assert!(!acked_any, "acknowledged records disappeared ({context})");
        return;
    }
    assert_eq!(catalog.entries.len(), 1, "{context}");
    let entry = &catalog.entries[0];
    assert_eq!(entry.format_version, 2, "{context}");
    match entry.state {
        CatalogSegmentState::Sealed => {
            let mut reader = SegmentReader::open_in(env, &entry.path)
                .unwrap_or_else(|error| panic!("sealed reader failed ({context}): {error}"));
            let manifest = reader.manifest_v2().expect("sealed v2 manifest").clone();
            assert_eq!(manifest.record_count, steps.len() as u64, "{context}");
            assert_eq!(
                manifest.committed_high_watermark,
                BASE_OFFSET + steps.len() as u64,
                "{context}"
            );
            let batch = reader.fetch(BASE_OFFSET, usize::MAX, usize::MAX).unwrap();
            assert_eq!(batch.records.len(), steps.len(), "{context}");
            for (index, fetched) in batch.records.iter().enumerate() {
                assert_eq!(fetched.offset, BASE_OFFSET + index as u64, "{context}");
                assert_eq!(fetched.record, steps[index].0, "{context}");
            }
        }
        CatalogSegmentState::Active => {
            let mut segment = ActiveSegment::recover_in(env, &entry.path)
                .unwrap_or_else(|error| panic!("recovery failed ({context}): {error}"));
            let committed = segment.committed_offset();
            assert!(
                committed >= run.acked_committed,
                "commit boundary regressed below acknowledgments ({context})"
            );
            assert!(
                committed <= BASE_OFFSET + steps.len() as u64,
                "boundary covers records that were never appended ({context})"
            );
            let batch = segment.fetch(BASE_OFFSET, usize::MAX, usize::MAX).unwrap();
            assert_eq!(
                batch.records.len(),
                (committed - BASE_OFFSET) as usize,
                "{context}"
            );
            for (index, fetched) in batch.records.iter().enumerate() {
                assert_eq!(fetched.offset, BASE_OFFSET + index as u64, "{context}");
                assert_eq!(
                    fetched.record, steps[index].0,
                    "visible record differs from what was produced ({context})"
                );
            }
            let floors = retry_window_floors(&batch.records);
            for (index, (record, _)) in steps.iter().enumerate() {
                let offset = BASE_OFFSET + index as u64;
                let floor = floors
                    .get(&(record.producer_id, record.producer_epoch))
                    .copied()
                    .unwrap_or(0);
                if record.sequence < floor {
                    // Evicted from the retry window; only reachable at scale.
                    continue;
                }
                let outcome = segment
                    .append(record.clone(), Durability::Fsync)
                    .unwrap_or_else(|error| panic!("history retry failed ({context}): {error}"));
                if offset < committed {
                    assert_eq!(outcome, AppendOutcome::Duplicate { offset }, "{context}");
                } else {
                    assert_eq!(outcome, AppendOutcome::Appended { offset }, "{context}");
                }
            }
            let replayed = segment.fetch(BASE_OFFSET, usize::MAX, usize::MAX).unwrap();
            assert_eq!(replayed.records.len(), steps.len(), "{context}");
        }
    }
}

/// Twin of the v1 sweep for the v2 format: crash before every operation and
/// during every write at every byte cut of an epoch-bearing workload.
#[test]
fn sim_v2_acknowledgment_oracle_holds_across_every_crash_point_and_byte_cut() {
    let steps = mixed_steps_v2();
    let trace = clean_run_v2(&steps, true);

    for op in 0..trace.len() as u64 {
        let context = format!("v2 crash-before op={op} seed={SEED:#x}");
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new("/log"));
        let env = sim.env(SEED);
        sim.set_fault(FaultPlan::CrashBefore(op));
        let run = run_workload_v2(&env, &steps, true);
        assert!(sim.has_crashed(), "{context}");
        sim.reboot();
        verify_v2_acknowledgment_oracle(&sim, &env, &run, &steps, &context);
    }

    for entry in trace
        .iter()
        .filter(|entry| entry.kind == TraceKind::HandleWrite)
    {
        for cut in 0..=entry.len as usize {
            let context = format!(
                "v2 torn-write op={} cut={cut} path={} seed={SEED:#x}",
                entry.index,
                entry.path.display()
            );
            let sim = SimStorage::new();
            sim.create_dir_all(Path::new("/log"));
            let env = sim.env(SEED);
            sim.set_fault(FaultPlan::CrashDuringWrite {
                op: entry.index,
                byte_cut: cut,
            });
            let run = run_workload_v2(&env, &steps, true);
            assert!(sim.has_crashed(), "{context}");
            sim.reboot();
            verify_v2_acknowledgment_oracle(&sim, &env, &run, &steps, &context);
        }
    }
}

/// Twin of the real-FS torn-tail test: tear every record write at every byte,
/// recover, and confirm truncation to the commit boundary plus idempotent
/// re-append of the torn suffix.
#[test]
fn sim_recovery_truncates_every_torn_record_write_and_preserves_idempotency() {
    let steps = vec![
        (record(0, b"one"), Durability::Fsync),
        (record(1, b"two-longer"), Durability::Fsync),
        (record(2, b"three"), Durability::Fsync),
    ];
    let create_ops = {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new("/log"));
        let env = sim.env(SEED);
        drop(ActiveSegment::create_in(&env, active_path(), descriptor(), config()).unwrap());
        sim.op_count()
    };
    let trace = clean_run(&steps, false);
    let record_writes: Vec<&TraceEntry> = trace
        .iter()
        .filter(|entry| {
            entry.kind == TraceKind::HandleWrite
                && entry.path == active_path()
                && entry.index >= create_ops
        })
        .collect();
    assert_eq!(record_writes.len(), steps.len());

    for (already_committed, entry) in record_writes.iter().enumerate() {
        for cut in 0..=entry.len as usize {
            let context = format!("op={} cut={cut} seed={SEED:#x}", entry.index);
            let sim = SimStorage::new();
            sim.create_dir_all(Path::new("/log"));
            let env = sim.env(SEED);
            sim.set_fault(FaultPlan::CrashDuringWrite {
                op: entry.index,
                byte_cut: cut,
            });
            run_workload(&env, &steps, false);
            assert!(sim.has_crashed(), "{context}");
            sim.reboot();

            let boundary = BASE_OFFSET + already_committed as u64;
            let mut segment = ActiveSegment::recover_in(&env, active_path())
                .unwrap_or_else(|error| panic!("recovery failed ({context}): {error}"));
            assert_eq!(segment.committed_offset(), boundary, "{context}");
            assert_eq!(segment.next_offset(), boundary, "{context}");
            assert_eq!(
                segment.recovery_report().truncated_bytes,
                cut as u64,
                "torn bytes were not truncated ({context})"
            );
            for (index, (record, _)) in steps.iter().enumerate().skip(already_committed) {
                assert_eq!(
                    segment.append(record.clone(), Durability::Fsync).unwrap(),
                    AppendOutcome::Appended {
                        offset: BASE_OFFSET + index as u64
                    },
                    "{context}"
                );
            }
            let batch = segment.fetch(BASE_OFFSET, usize::MAX, usize::MAX).unwrap();
            assert_eq!(batch.records.len(), steps.len(), "{context}");
        }
    }
}

/// Every single-byte flip in the durable artifacts of an active segment must
/// surface as corruption or a commit-boundary mismatch, never be accepted.
#[test]
fn sim_single_byte_corruption_of_active_artifacts_is_always_detected() {
    let steps = vec![
        (record(0, b"guarded"), Durability::Fsync),
        (record(1, b"protected"), Durability::Fsync),
    ];
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new("/log"));
    let env = sim.env(SEED);
    let run = run_workload(&env, &steps, false);
    assert!(run.completed);
    let pristine = sim.snapshot();
    let commit_path = Path::new(ROOT).join("sweep.commit");

    for path in [active_path(), commit_path] {
        let length = pristine.files[&path].len();
        for byte_index in 0..length {
            let context = format!("path={} byte={byte_index}", path.display());
            sim.restore(&pristine);
            sim.corrupt(&path, byte_index, 0xff);

            let catalog = discover_read_only(&sim, &env, &context);
            assert!(
                catalog.entries.is_empty(),
                "corruption accepted ({context})"
            );
            assert_eq!(catalog.quarantined.len(), 1, "{context}");
            assert!(
                catalog.quarantined[0]
                    .reasons
                    .iter()
                    .any(|reason| matches!(reason, QuarantineReason::InvalidArtifact(_))),
                "{context}: {:?}",
                catalog.quarantined[0].reasons
            );
            let error = match ActiveSegment::recover_in(&env, active_path()) {
                Ok(_) => panic!("recovery accepted corruption ({context})"),
                Err(error) => error,
            };
            assert!(
                matches!(
                    error,
                    LogError::Corrupt { .. } | LogError::CommitBoundaryMismatch(_)
                ),
                "{context}: {error}"
            );
        }
    }
}

/// Sealed-artifact flips: segment and manifest corruption is quarantined;
/// index corruption is detected and rebuilt to pristine bytes on open; the
/// commit marker is not consulted after sealing (frozen v1 behavior).
#[test]
fn sim_single_byte_corruption_of_sealed_artifacts_is_never_silently_accepted() {
    let steps = vec![
        (record(0, b"sealed-a"), Durability::Fsync),
        (record(1, b"sealed-b"), Durability::Fsync),
    ];
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new("/log"));
    let env = sim.env(SEED);
    let run = run_workload(&env, &steps, true);
    assert!(run.completed);
    let pristine = sim.snapshot();
    let segment_path = Path::new(ROOT).join("sweep.segment");
    let manifest_path = Path::new(ROOT).join("sweep.manifest.json");
    let index_path = Path::new(ROOT).join("sweep.index");
    let commit_path = Path::new(ROOT).join("sweep.commit");

    for path in [&segment_path, &manifest_path] {
        let length = pristine.files[path].len();
        for byte_index in 0..length {
            let context = format!("path={} byte={byte_index}", path.display());
            sim.restore(&pristine);
            sim.corrupt(path, byte_index, 0xff);
            let catalog = discover_read_only(&sim, &env, &context);
            assert!(
                catalog.entries.is_empty(),
                "corruption accepted ({context})"
            );
            assert_eq!(catalog.quarantined.len(), 1, "{context}");
            assert!(
                SegmentReader::open_in(&env, &segment_path).is_err(),
                "{context}"
            );
        }
    }

    let index_length = pristine.files[&index_path].len();
    for byte_index in 0..index_length {
        let context = format!("index byte={byte_index}");
        sim.restore(&pristine);
        sim.corrupt(&index_path, byte_index, 0xff);
        let mut reader = SegmentReader::open_in(&env, &segment_path)
            .unwrap_or_else(|error| panic!("index must be rebuildable ({context}): {error}"));
        assert_eq!(
            sim.snapshot().files[&index_path],
            pristine.files[&index_path],
            "index was not rebuilt to canonical bytes ({context})"
        );
        let batch = reader.fetch(BASE_OFFSET, usize::MAX, usize::MAX).unwrap();
        assert_eq!(batch.records.len(), steps.len(), "{context}");
    }

    let commit_length = pristine.files[&commit_path].len();
    for byte_index in 0..commit_length {
        sim.restore(&pristine);
        sim.corrupt(&commit_path, byte_index, 0xff);
        let catalog = discover_read_only(&sim, &env, "sealed commit flip");
        assert_eq!(catalog.entries.len(), 1);
        assert_eq!(catalog.entries[0].state, CatalogSegmentState::Sealed);
    }
}

fn range_config() -> SegmentConfig {
    SegmentConfig {
        max_record_bytes: 256,
        max_group_bytes: 512,
        // Small enough that the workload rolls several times, so the
        // truncation crosses real segment boundaries.
        max_segment_bytes: 512,
        max_segment_records: 100,
        index_stride: 2,
    }
}

fn range_descriptor() -> SegmentDescriptor {
    SegmentDescriptor {
        segment_id: Uuid::from_u128(1),
        topic: "events.v1".to_owned(),
        topic_epoch: 7,
        lineage: RangeLineage::root(Uuid::from_u128(100)),
        base_offset: 0,
    }
}

/// One producer whose sequences equal their offsets, so "the next sequence"
/// after any surviving frontier is just the range's next offset.
fn range_record(sequence: u64) -> LogRecord {
    LogRecord {
        producer_id: Uuid::from_u128(400),
        producer_epoch: 0,
        sequence,
        timestamp_millis: 1_700_000_000_000 + sequence as i64,
        attributes: 0,
        key: b"key".to_vec(),
        value: format!("value-{sequence:04}").into_bytes(),
    }
}

/// The one workload both sweeps run: identical fill, identical roll count
/// expectations, so the two formats' sweeps cannot silently diverge
/// (review).
fn fill_rolled_range(mut set: SegmentSet) -> SegmentSet {
    for sequence in 0..30 {
        set.append_group(
            &[range_record(sequence)],
            Durability::Fsync,
            Uuid::from_u128(1000 + sequence as u128),
        )
        .unwrap();
    }
    assert!(
        set.sealed().len() >= 2,
        "the workload must roll at least twice"
    );
    set
}

fn build_rolled_range(env: &Env) -> SegmentSet {
    fill_rolled_range(
        SegmentSet::create_in(env, Path::new(ROOT), range_descriptor(), range_config()).unwrap(),
    )
}

/// The same rolled workload in the proof-carrying v2 format (#429): the
/// truncation sweep must hold for the format whose intent marker carries the
/// extra identity fields, or the marker's v2 arm is proven only by unit
/// round-trips and never by a crash.
fn build_rolled_range_v2(env: &Env) -> SegmentSet {
    fill_rolled_range(
        SegmentSet::create_v2_in(
            env,
            Path::new(ROOT),
            vtop_log::SegmentDescriptorV2 {
                segment_id: Uuid::from_u128(1),
                topic: "events.v1".to_owned(),
                topic_epoch: 7,
                lineage: RangeLineage::root(Uuid::from_u128(100)),
                base_offset: 0,
                segment_generation: 3,
                creation_node_id: Uuid::from_u128(500),
                creation_fencing_epoch: 5,
            },
            vtop_log::SegmentConfigV2 {
                max_record_bytes: 256,
                max_group_bytes: 1024,
                max_segment_bytes: 4096,
                // Rolls by COUNT rather than bytes: v2 frames carry proof
                // overhead, and a byte bound tuned for v1 would make the roll
                // pattern differ between the two sweeps for no reason the
                // sweep cares about.
                max_segment_records: 8,
                index_stride: 2,
                // The floor of the permitted range: chunking granularity is
                // orthogonal to what this sweep exercises.
                chunk_size: 64 * 1024,
            },
        )
        .unwrap(),
    )
}

/// Cross-segment truncation sweep: crash before every storage operation of a
/// below-tail truncate. The durable intent marker means every reachable
/// crash state must reopen as either the fully truncated range or the fully
/// intact one — never a quarantined in-between — with no marker left behind
/// and the producer able to continue at whichever frontier survived.
#[test]
fn sim_cross_segment_truncation_completes_or_never_starts_at_every_crash_boundary() {
    sweep_cross_segment_truncation(&build_rolled_range);
}

/// The identical sweep over a v2 range (#429): the marker's v2 arm carries
/// the descriptor fields v1 has no room for, and every crash boundary must
/// rebuild the v2 replacement from those bytes exactly as v1 rebuilds its
/// own — the wrong-identity failure the old refusal guarded against is now
/// guarded by this sweep instead.
#[test]
fn sim_cross_segment_truncation_survives_every_crash_boundary_on_a_v2_range() {
    sweep_cross_segment_truncation(&build_rolled_range_v2);
}

fn sweep_cross_segment_truncation(build: &dyn Fn(&Env) -> SegmentSet) {
    // Clean run: learn the cut and which operations belong to the truncation.
    let (cut, full_end, truncate_start, truncate_end) = {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new(ROOT));
        let env = sim.env(SEED);
        let mut set = build(&env);
        let cut = set.sealed()[1].base_offset();
        let full_end = set.next_offset();
        let start = sim.op_count();
        set.truncate_to(cut).unwrap();
        (cut, full_end, start, sim.op_count())
    };

    for op in truncate_start..truncate_end {
        let context = format!("crash-before op={op} seed={SEED:#x}");
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new(ROOT));
        let env = sim.env(SEED);
        let mut set = build(&env);
        assert_eq!(
            set.sealed()[1].base_offset(),
            cut,
            "workload must be deterministic ({context})"
        );
        sim.set_fault(FaultPlan::CrashBefore(op));
        assert!(
            set.truncate_to(cut).is_err(),
            "the crash must surface ({context})"
        );
        assert!(sim.has_crashed(), "{context}");
        drop(set);
        sim.reboot();

        let mut reopened = SegmentSet::open_in(&env, Path::new(ROOT))
            .unwrap_or_else(|error| panic!("every crash state must reopen ({context}): {error}"))
            .unwrap_or_else(|| panic!("the range disappeared ({context})"));
        let next = reopened.next_offset();
        assert!(
            next == cut || next == full_end,
            "the range must be fully truncated or fully intact, found next={next} ({context})"
        );
        let catalog = discover_read_only(&sim, &env, &context);
        assert!(
            catalog.truncate_intent.is_none(),
            "no marker may survive a reopen ({context})"
        );

        // The producer continues at whichever frontier survived — the
        // inherited-frontier oracle. Offsets equal sequences here.
        reopened
            .append_group(
                &[range_record(next)],
                Durability::Fsync,
                Uuid::from_u128(90_000),
            )
            .unwrap_or_else(|error| {
                panic!("the producer must continue after recovery ({context}): {error}")
            });
        assert_eq!(reopened.next_offset(), next + 1, "{context}");
        let batch = reopened
            .fetch_through(0, usize::MAX, usize::MAX, next + 1)
            .unwrap();
        assert_eq!(
            batch.records.len() as u64,
            next + 1,
            "the surviving range must be contiguous ({context})"
        );
        for (index, fetched) in batch.records.iter().enumerate() {
            assert_eq!(fetched.offset, index as u64, "{context}");
        }
    }
}

/// Storage errors at every operation of a cut across segments, and of one
/// inside the tail, in a process that goes on: one error, and a disk that fails
/// from there on and comes back later.
/// The cut is done or the whole range is there, the set still answers, the cut
/// asked for again is done, the set takes records, and a restart later finds
/// what it wrote. The set used to be left without a tail, and every later call
/// panicked. A marker that was written although its write failed used to
/// stay, and the restart then cut the records written since. A cut inside the
/// tail went on claiming records whose bytes were gone.
#[test]
fn sim_a_truncation_goes_on_after_an_error_at_every_operation() {
    let kind = std::io::ErrorKind::Other;
    let builds: [&dyn Fn(&Env) -> SegmentSet; 2] = [&build_rolled_range, &build_rolled_range_v2];
    let cases = builds.into_iter().enumerate();
    for (format, build, in_tail) in cases.flat_map(|(n, b)| [(n, b, false), (n, b, true)]) {
        let started = |fault: Option<FaultPlan>| {
            let sim = SimStorage::new();
            sim.create_dir_all(Path::new(ROOT));
            let env = sim.env(SEED);
            let mut set = build(&env);
            let end = set.next_offset();
            let cut = if in_tail {
                set.active().base_offset() + 1
            } else {
                set.sealed()[1].base_offset()
            };
            assert!(cut < end, "the tail holds two records or more");
            let first = sim.op_count();
            sim.set_fault(fault.unwrap_or(FaultPlan::None));
            let outcome = set.truncate_to(cut);
            (sim, env, set, cut, end, first, outcome)
        };
        let (sim, _, _, _, _, first, clean) = started(None);
        clean.unwrap();
        let (mut done, mut undone, mut closed) = (0, 0, 0);
        for op in first..sim.op_count() {
            for lasts in [false, true] {
                let fault = || {
                    Some(if lasts {
                        FaultPlan::FailOpsFrom { op, kind }
                    } else {
                        FaultPlan::FailOp { op, kind }
                    })
                };
                let context = format!(
                    "format={format} in_tail={in_tail} op={op} lasts={lasts} seed={SEED:#x}"
                );
                let (sim, env, mut set, cut, end, _, outcome) = started(fault());
                match &outcome {
                    Ok(outcome) => {
                        assert_eq!((set.next_offset(), outcome.next_offset), (cut, cut));
                        done += 1;
                    }
                    Err(_) if set.is_closed() => {
                        assert!(lasts, "one error leaves the range open ({context})");
                        // What it refuses, and what it still answers.
                        assert_eq!(set.next_offset(), cut, "{context}");
                        let (id, epoch) =
                            (range_record(0).producer_id, range_record(0).producer_epoch);
                        assert_eq!(set.next_sequence(id, epoch), 0, "{context}");
                        set.commit().unwrap_err();
                        sim.set_fault(FaultPlan::None);
                        // Up to the cut, or up to the tail that was given up.
                        let there = if in_tail { cut - 1 } else { cut };
                        let read = set.fetch_through(0, usize::MAX, usize::MAX, end);
                        assert_eq!(read.unwrap().next_offset, there, "{context}");
                        let rest = set.fetch_through(there, usize::MAX, usize::MAX, end);
                        assert_eq!(rest.is_err(), in_tail, "{context}");
                        assert!(set.is_closed(), "{context}");
                        closed += 1;
                    }
                    Err(_) => {
                        assert_eq!(set.next_offset(), end, "it cut nothing ({context})");
                        undone += 1;
                    }
                }
                sim.set_fault(FaultPlan::None);
                set.truncate_to(cut)
                    .unwrap_or_else(|error| panic!("the cut must go on ({context}): {error}"));
                assert_eq!(set.next_offset(), cut, "{context}");
                set.append_group(
                    &[range_record(cut)],
                    Durability::Fsync,
                    Uuid::from_u128(90_000),
                )
                .unwrap_or_else(|error| panic!("it must take records ({context}): {error}"));
                drop(set);
                let mut reopened = SegmentSet::open_in(&env, Path::new(ROOT)).unwrap().unwrap();
                assert_eq!(reopened.next_offset(), cut + 1, "{context}");
                let batch = reopened
                    .fetch_through(0, usize::MAX, usize::MAX, cut + 1)
                    .unwrap();
                assert_eq!(batch.records.len() as u64, cut + 1, "{context}");

                // Nobody asks for the cut again. What the set takes from here
                // on stays, also over a restart.
                let (sim, env, mut set, ..) = started(fault());
                sim.set_fault(FaultPlan::None);
                let next = set.next_offset();
                set.append_group(
                    &[range_record(next)],
                    Durability::Fsync,
                    Uuid::from_u128(90_001),
                )
                .unwrap_or_else(|error| panic!("it must take records ({context}): {error}"));
                drop(set);
                let mut reopened = SegmentSet::open_in(&env, Path::new(ROOT)).unwrap().unwrap();
                assert_eq!(reopened.next_offset(), next + 1, "{context}");
                let batch = reopened
                    .fetch_through(0, usize::MAX, usize::MAX, next + 1)
                    .unwrap();
                assert_eq!(batch.records.len() as u64, next + 1, "{context}");

                // The power fails instead, right after the error.
                let (sim, env, set, cut, end, _, _) = started(fault());
                drop(set);
                sim.crash();
                sim.reboot();
                sim.set_fault(FaultPlan::None);
                let reopened = SegmentSet::open_in(&env, Path::new(ROOT))
                    .unwrap_or_else(|error| panic!("a power loss then ({context}): {error}"))
                    .unwrap();
                let next = reopened.next_offset();
                assert!(next == cut || next == end, "next={next} ({context})");
            }
        }
        assert!(
            done > 0 && undone > 0 && closed > 0,
            "in_tail={in_tail} done={done} undone={undone} closed={closed}"
        );
    }
}

/// A disk that starts to fail in the middle of a retention pass, and then fails
/// an append or a cut, and comes back later. The retention may be promised on
/// disk while the process knows nothing of it. Reopening the range finishes it,
/// so the range begins later than the one it replaces. That was refused as
/// another range, and the range stayed closed until a restart.
#[test]
fn sim_a_retention_that_fails_does_not_keep_the_range_closed() {
    let kind = std::io::ErrorKind::Other;
    let policy = vtop_log::RetentionPolicy {
        max_total_bytes: 600,
    };
    let started = |fault: Option<u64>| {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new(ROOT));
        let env = sim.env(SEED);
        let mut set = build_rolled_range(&env);
        let (first, end) = (sim.op_count(), set.next_offset());
        if let Some(op) = fault {
            sim.set_fault(FaultPlan::FailOpsFrom { op, kind });
        }
        let outcome = set.retain(&policy, end);
        (sim, env, set, first, outcome)
    };
    let (sim, _, _, first, clean) = started(None);
    assert!(clean.unwrap().segments_removed > 0);
    // The append or the cut fails at one of its steps. The first ones, a seek
    // or a read, change nothing, and only a write that fails has the range
    // reopened. A cut can have fewer steps than are tried here.
    for (cuts, steps) in [(false, 0..4_u64), (true, 0..12)] {
        let mut moved = 0;
        let ops = first..sim.op_count();
        for (op, step) in ops.flat_map(|op| steps.clone().map(move |step| (op, step))) {
            let context = format!("cuts={cuts} op={op} step={step} seed={SEED:#x}");
            let (sim, env, mut set, ..) = started(Some(op));
            let base = set.base_offset();
            let op = sim.op_count() + step;
            sim.set_fault(FaultPlan::FailOpsFrom { op, kind });
            let append = |set: &mut SegmentSet| {
                let record = range_record(set.next_offset());
                set.append_group(&[record], Durability::Fsync, Uuid::from_u128(90_002))
            };
            if cuts {
                let cut = set.active().base_offset() + 1;
                if set.truncate_to(cut).is_ok() {
                    continue;
                }
            } else {
                append(&mut set).unwrap_err();
            }
            sim.set_fault(FaultPlan::None);
            append(&mut set)
                .unwrap_or_else(|error| panic!("it must take records ({context}): {error}"));
            moved += u32::from(base == 0 && set.base_offset() > 0);
            let end = set.next_offset();
            drop(set);
            let mut reopened = SegmentSet::open_in(&env, Path::new(ROOT)).unwrap().unwrap();
            let start = reopened.base_offset();
            assert_eq!(reopened.next_offset(), end, "{context}");
            let batch = reopened
                .fetch_through(start, usize::MAX, usize::MAX, end)
                .unwrap();
            let offsets: Vec<u64> = batch.records.iter().map(|record| record.offset).collect();
            assert_eq!(offsets, (start..end).collect::<Vec<_>>(), "{context}");
        }
        assert!(moved > 0, "cuts={cuts}: no retention was left half done");
    }
}

/// The same for the header rewrite of an empty tail, which also gives the
/// tail up while it works.
#[test]
fn sim_a_header_rewrite_that_fails_leaves_a_range_that_goes_on() {
    let kind = std::io::ErrorKind::Other;
    let started = |fault: FaultPlan| {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new(ROOT));
        let env = sim.env(SEED);
        let mut set =
            SegmentSet::create_in(&env, Path::new(ROOT), range_descriptor(), range_config())
                .unwrap();
        let first = sim.op_count();
        sim.set_fault(fault);
        let limits = vtop_log::RollThresholds {
            max_segment_bytes: Some(range_config().max_segment_bytes * 2),
            ..Default::default()
        };
        let outcome = set.reconfigure(limits, Uuid::from_u128(80_000));
        (sim, env, set, limits, first, outcome)
    };
    let (sim, _, _, _, first, clean) = started(FaultPlan::None);
    clean.unwrap();
    let mut closed = 0;
    for op in first..sim.op_count() {
        for fault in [
            FaultPlan::FailOp { op, kind },
            FaultPlan::FailOpsFrom { op, kind },
        ] {
            let context = format!("fault={fault:?} seed={SEED:#x}");
            let (sim, env, mut set, limits, _, _) = started(fault);
            assert_eq!(set.next_offset(), 0, "{context}");
            closed += u64::from(set.is_closed());
            sim.set_fault(FaultPlan::None);
            set.append_group(
                &[range_record(0)],
                Durability::Fsync,
                Uuid::from_u128(90_000),
            )
            .unwrap_or_else(|error| panic!("it must take records ({context}): {error}"));
            set.reconfigure(limits, Uuid::from_u128(80_001))
                .unwrap_or_else(|error| panic!("and new limits ({context}): {error}"));
            drop(set);
            let reopened = SegmentSet::open_in(&env, Path::new(ROOT)).unwrap().unwrap();
            assert_eq!(reopened.next_offset(), 1, "{context}");
        }
    }
    assert!(closed > 0, "a disk that goes on failing closes the range");
}

/// Inject one storage error at every operation of a durable append workload:
/// the error must surface with its kind intact, poisoned writers must refuse
/// further appends, and recovery must always restore a consistent state.
#[test]
fn sim_injected_storage_errors_surface_poison_and_stay_recoverable() {
    let first = record(0, b"first");
    let second = record(1, b"second");
    let steps = vec![
        (first.clone(), Durability::Fsync),
        (second.clone(), Durability::Fsync),
    ];
    let total = clean_run(&steps, false).len();

    for kind in [
        std::io::ErrorKind::PermissionDenied,
        std::io::ErrorKind::WriteZero,
    ] {
        for op in 0..total as u64 {
            let context = format!("op={op} kind={kind:?} seed={SEED:#x}");
            let sim = SimStorage::new();
            sim.create_dir_all(Path::new("/log"));
            let env = sim.env(SEED);
            sim.set_fault(FaultPlan::FailOp { op, kind });

            let assert_injected = |error: &LogError, context: &str| match error {
                LogError::Io { source, .. } => {
                    assert_eq!(source.kind(), kind, "{context}");
                }
                other => panic!("expected injected Io error ({context}), got {other}"),
            };

            let mut segment =
                match ActiveSegment::create_in(&env, active_path(), descriptor(), config()) {
                    Ok(segment) => segment,
                    Err(error) => {
                        assert_injected(&error, &context);
                        discover_read_only(&sim, &env, &context);
                        continue;
                    }
                };
            let mut failed_at = None;
            for (index, (record, durability)) in steps.iter().enumerate() {
                match segment.append(record.clone(), *durability) {
                    Ok(AppendOutcome::Appended { .. }) => {}
                    Ok(outcome) => panic!("unexpected outcome {outcome:?} ({context})"),
                    Err(error) => {
                        assert_injected(&error, &context);
                        failed_at = Some(index);
                        break;
                    }
                }
            }
            let Some(failed_at) = failed_at else {
                assert!(
                    op >= total as u64,
                    "no step surfaced the injection ({context})"
                );
                continue;
            };

            let retried = segment.append(steps[failed_at].0.clone(), Durability::Fsync);
            match retried {
                Ok(AppendOutcome::Appended { offset }) => {
                    assert_eq!(offset, BASE_OFFSET + failed_at as u64, "{context}");
                }
                Err(LogError::WriterPoisoned) => {}
                other => panic!("retry must append or report poisoning ({context}): {other:?}"),
            }
            drop(segment);

            let mut recovered = ActiveSegment::recover_in(&env, active_path())
                .unwrap_or_else(|error| panic!("recovery failed ({context}): {error}"));
            assert!(
                recovered.committed_offset() >= BASE_OFFSET + failed_at as u64,
                "acked records lost ({context})"
            );
            for (index, (record, _)) in steps.iter().enumerate() {
                let offset = BASE_OFFSET + index as u64;
                let outcome = recovered.append(record.clone(), Durability::Fsync).unwrap();
                assert_eq!(outcome.offset(), offset, "{context}");
            }
            let batch = recovered
                .fetch(BASE_OFFSET, usize::MAX, usize::MAX)
                .unwrap();
            assert_eq!(batch.records.len(), steps.len(), "{context}");
        }
    }
}

/// A disk that fills during a roll, at every storage operation of the roll,
/// and stays full until it is freed (#881, finding 1).
///
/// The cluster soak filled a follower's data directory while its tail was
/// due to roll. The failed roll left the range with no tail, and every later
/// call panicked — `/metrics` included — until the process was restarted,
/// even after the disk was freed. A full disk is an operational condition,
/// not a programming error: the range must keep answering (with an error
/// where it cannot write), and must append again once space is back,
/// without a restart and without losing or reordering a record.
#[test]
fn sim_a_roll_that_hits_a_full_disk_fails_closed_and_recovers_once_space_is_freed() {
    sweep_roll_under_full_disk(&build_rolled_range);
}

/// A follower writes a whole group and commits it once. If that commit fails,
/// the log holds records it can never commit. An append on top of them stays
/// refused: rebuilt from disk the log ends lower, and the append would land
/// below the offset its caller checked. A cut to the committed offset gives
/// them up, and the log goes on without a reopen.
#[test]
fn sim_a_cut_gives_up_what_a_failed_commit_left() {
    let builds: [fn(&Env) -> SegmentSet; 2] = [build_rolled_range, build_rolled_range_v2];
    for build in builds {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new(ROOT));
        let env = sim.env(SEED);
        let mut set = build(&env);
        let append = |set: &mut SegmentSet, durability| {
            let sequence = set.next_offset();
            let successor = Uuid::from_u128(50_000 + u128::from(sequence));
            set.append_group(&[range_record(sequence)], durability, successor)
        };
        append(&mut set, Durability::Fsync).unwrap();
        // The second only if the first one rolled, which commits.
        while set.next_offset() == set.committed_offset() {
            append(&mut set, Durability::Buffered).unwrap();
        }
        let (committed, next) = (set.committed_offset(), set.next_offset());
        sim.set_fault(FaultPlan::FailOpsFrom {
            op: sim.op_count(),
            kind: std::io::ErrorKind::StorageFull,
        });
        set.commit().unwrap_err();
        assert!(
            set.truncate_to(committed).is_err(),
            "the disk is still full"
        );
        assert_eq!(
            (set.committed_offset(), set.next_offset()),
            (committed, next)
        );

        sim.set_fault(FaultPlan::None);
        append(&mut set, Durability::Fsync).unwrap_err();
        assert_eq!(
            (set.committed_offset(), set.next_offset()),
            (committed, next)
        );
        set.truncate_to(committed).unwrap();
        assert_eq!(set.next_offset(), committed);
        for _ in 0..3 {
            append(&mut set, Durability::Fsync).unwrap();
        }
        let end = committed + 3;
        let held = set.fetch_through(0, usize::MAX, usize::MAX, end).unwrap();
        let sequences: Vec<_> = held.records.iter().map(|held| held.offset).collect();
        assert_eq!(sequences, (0..end).collect::<Vec<_>>());
        drop(set);
        let reopened = SegmentSet::open_in(&env, Path::new(ROOT)).unwrap().unwrap();
        assert_eq!(reopened.next_offset(), end);
    }
}

/// The same sweep over a v2 range: its seal publishes a chunk sidecar and a
/// richer manifest, so it has more steps a full disk can land on.
#[test]
fn sim_a_v2_roll_that_hits_a_full_disk_fails_closed_and_recovers_once_space_is_freed() {
    sweep_roll_under_full_disk(&build_rolled_range_v2);
}

fn sweep_roll_under_full_disk(build: &dyn Fn(&Env) -> SegmentSet) {
    // Clean run: find the next append that rolls, and the storage
    // operations that append issues.
    let (rolling_sequence, roll_start, roll_end) = {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new(ROOT));
        let env = sim.env(SEED);
        let mut set = build(&env);
        loop {
            let sequence = set.next_offset();
            let sealed_before = set.sealed().len();
            let start = sim.op_count();
            set.append_group(
                &[range_record(sequence)],
                Durability::Fsync,
                Uuid::from_u128(50_000 + sequence as u128),
            )
            .unwrap();
            if set.sealed().len() > sealed_before {
                break (sequence, start, sim.op_count());
            }
        }
    };
    assert!(
        roll_end > roll_start,
        "the rolling append must touch storage"
    );

    for op in roll_start..roll_end {
        let context = format!("disk full from op={op} seed={SEED:#x}");
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new(ROOT));
        let env = sim.env(SEED);
        let mut set = build(&env);
        while set.next_offset() < rolling_sequence {
            let sequence = set.next_offset();
            set.append_group(
                &[range_record(sequence)],
                Durability::Fsync,
                Uuid::from_u128(50_000 + sequence as u128),
            )
            .unwrap();
        }
        let base = set.base_offset();

        // The disk fills at `op` and stays full.
        sim.set_fault(FaultPlan::FailOpsFrom {
            op,
            kind: std::io::ErrorKind::StorageFull,
        });
        let first = set.append_group(
            &[range_record(rolling_sequence)],
            Durability::Fsync,
            Uuid::from_u128(60_000),
        );
        let acked = match first {
            Ok(outcomes) => {
                assert_eq!(outcomes[0].offset(), rolling_sequence, "{context}");
                rolling_sequence + 1
            }
            Err(_) => rolling_sequence,
        };

        // Still full. Every accessor answers instead of panicking, and the
        // range still describes exactly what it acknowledged.
        assert_eq!(set.base_offset(), base, "{context}");
        assert_eq!(set.next_offset(), acked, "{context}");
        assert_eq!(set.committed_offset(), acked, "{context}");
        let _ = set.fetch_through(0, usize::MAX, usize::MAX, acked);
        let _ = set.sealed().len();
        let _ = set.active().next_offset();
        assert!(
            set.append_group(
                &[range_record(acked)],
                Durability::Fsync,
                Uuid::from_u128(60_001),
            )
            .is_err(),
            "a write to a full disk must fail ({context})"
        );
        assert!(set.commit().is_err() || set.committed_offset() == acked);
        assert_eq!(set.next_offset(), acked, "{context}");

        // Space is freed. The same set appends again — no reopen, no restart —
        // at exactly the frontier it acknowledged, and keeps rolling.
        sim.set_fault(FaultPlan::None);
        let resumed_to = acked + 12;
        for sequence in acked..resumed_to {
            let outcomes = set
                .append_group(
                    &[range_record(sequence)],
                    Durability::Fsync,
                    Uuid::from_u128(70_000 + sequence as u128),
                )
                .unwrap_or_else(|error| {
                    panic!(
                        "append {sequence} must succeed once space is freed ({context}): {error}"
                    )
                });
            assert_eq!(outcomes[0].offset(), sequence, "{context}");
        }
        assert_eq!(set.committed_offset(), resumed_to, "{context}");
        let read_back = |set: &mut SegmentSet, context: &str| {
            let batch = set
                .fetch_through(0, usize::MAX, usize::MAX, resumed_to)
                .unwrap_or_else(|error| panic!("read must succeed ({context}): {error}"));
            assert_eq!(batch.records.len() as u64, resumed_to, "{context}");
            for (index, fetched) in batch.records.iter().enumerate() {
                assert_eq!(fetched.offset, index as u64, "{context}");
                assert_eq!(
                    fetched.record.value,
                    range_record(index as u64).value,
                    "{context}"
                );
            }
        };
        read_back(&mut set, &context);
        drop(set);

        // And what it left on disk is a range that opens cleanly.
        let mut reopened = SegmentSet::open_in(&env, Path::new(ROOT))
            .unwrap_or_else(|error| panic!("the range must reopen ({context}): {error}"))
            .unwrap_or_else(|| panic!("the range disappeared ({context})"));
        assert_eq!(reopened.next_offset(), resumed_to, "{context}");
        read_back(&mut reopened, &format!("{context}, reopened"));
    }
}

#[derive(Clone, Copy, Debug)]
enum RangeFormat {
    V1,
    V2,
}

fn range_descriptor_v2() -> vtop_log::SegmentDescriptorV2 {
    vtop_log::SegmentDescriptorV2 {
        base_offset: 0,
        ..descriptor_v2()
    }
}

/// What a data node does at every start: finish a first segment an earlier
/// start left unfinished, then open the range, or create its first segment
/// when there is none.
fn start_range(env: &Env, format: RangeFormat) -> VtopLogResult<SegmentSet> {
    let root = Path::new(ROOT);
    match format {
        RangeFormat::V1 => {
            SegmentSet::finish_creation_in(env, root, &range_descriptor(), range_config())?
        }
        RangeFormat::V2 => {
            SegmentSet::finish_creation_v2_in(env, root, &range_descriptor_v2(), config_v2())?
        }
    };
    if let Some(set) = SegmentSet::open_in(env, root)? {
        return Ok(set);
    }
    match format {
        RangeFormat::V1 => SegmentSet::create_in(env, root, range_descriptor(), range_config()),
        RangeFormat::V2 => SegmentSet::create_v2_in(env, root, range_descriptor_v2(), config_v2()),
    }
}

/// How a start of a range was interrupted.
#[derive(Clone, Copy, Debug)]
enum StartFault {
    /// Power lost before the operation: nothing unsynced survives.
    PowerLossBefore(u64),
    /// Power lost inside a write, which reaches the disk cut at a byte.
    PowerLossDuringWrite { op: u64, byte_cut: usize },
    /// The process killed before the operation: the page cache survives, so
    /// the next start sees bytes that were written but never synced.
    KilledBefore(u64),
}

const FIRST_START_RECORDS: u64 = 2;

fn append_range_record(set: &mut SegmentSet, sequence: u64) -> VtopLogResult<()> {
    set.append_group(
        &[range_record(sequence)],
        Durability::Fsync,
        Uuid::from_u128(1000 + u128::from(sequence)),
    )
    .map(|_| ())
}

/// Create the first segment and append to it, returning how many records were
/// acknowledged before the fault.
fn first_start(env: &Env, format: RangeFormat) -> u64 {
    let Ok(mut set) = start_range(env, format) else {
        return 0;
    };
    (0..FIRST_START_RECORDS)
        .take_while(|sequence| append_range_record(&mut set, *sequence).is_ok())
        .count() as u64
}

/// Run `start` under `fault`, leaving the disk as the next start finds it.
fn interrupt<T>(sim: &SimStorage, fault: StartFault, start: impl FnOnce() -> T) -> T {
    sim.set_fault(match fault {
        StartFault::PowerLossBefore(op) => FaultPlan::CrashBefore(op),
        StartFault::PowerLossDuringWrite { op, byte_cut } => {
            FaultPlan::CrashDuringWrite { op, byte_cut }
        }
        // Every operation from here on fails, so the process gets nothing
        // more done, cleanup included, and nothing it wrote is dropped.
        StartFault::KilledBefore(op) => FaultPlan::FailOpsFrom {
            op,
            kind: std::io::ErrorKind::Other,
        },
    });
    let outcome = start();
    if matches!(fault, StartFault::KilledBefore(_)) {
        sim.set_fault(FaultPlan::None);
    } else {
        assert!(sim.has_crashed(), "{fault:?} did not trigger");
        sim.reboot();
    }
    outcome
}

fn interrupted_first_start(format: RangeFormat, fault: StartFault) -> (SimStorage, Env, u64) {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(ROOT));
    let env = sim.env(SEED);
    let acked = interrupt(&sim, fault, || first_start(&env, format));
    (sim, env, acked)
}

/// The next start must open the range, with every acknowledged record in it,
/// and the range must take new records. Refusing to open is a failure: nothing
/// but an operator gets a refused node running again.
fn assert_next_start_opens(
    sim: &SimStorage,
    env: &Env,
    format: RangeFormat,
    acked: u64,
    context: &str,
) {
    let mut set = start_range(env, format)
        .unwrap_or_else(|error| panic!("the range must reopen ({context}): {error}"));
    let next = set.next_offset();
    assert!(
        (acked..=FIRST_START_RECORDS).contains(&next),
        "{acked} record(s) were acknowledged and the range reopened at {next} ({context})"
    );
    append_range_record(&mut set, next)
        .unwrap_or_else(|error| panic!("the reopened range takes no record ({context}): {error}"));
    let batch = set
        .fetch_through(0, usize::MAX, usize::MAX, next + 1)
        .unwrap();
    let read: Vec<_> = batch
        .records
        .iter()
        .map(|fetched| (fetched.offset, fetched.record.clone()))
        .collect();
    let expected: Vec<_> = (0..=next)
        .map(|sequence| (sequence, range_record(sequence)))
        .collect();
    assert_eq!(read, expected, "{context}");
    let catalog = discover_read_only(sim, env, context);
    assert!(
        catalog.quarantined.is_empty(),
        "{:?} ({context})",
        catalog.quarantined
    );
}

/// Every point at which the storage operations in `trace` can be interrupted,
/// with the byte cuts of the writes chosen by `cuts`.
fn faults_in(trace: &[TraceEntry], cuts: impl Fn(usize) -> Vec<usize>) -> Vec<StartFault> {
    let mut faults = Vec::new();
    for entry in trace {
        faults.push(StartFault::PowerLossBefore(entry.index));
        faults.push(StartFault::KilledBefore(entry.index));
        if entry.kind == TraceKind::HandleWrite {
            faults.extend(cuts(entry.len as usize).into_iter().map(|byte_cut| {
                StartFault::PowerLossDuringWrite {
                    op: entry.index,
                    byte_cut,
                }
            }));
        }
    }
    faults
}

/// Every point at which the first start of a range can be interrupted.
fn first_start_faults(format: RangeFormat, cuts: impl Fn(usize) -> Vec<usize>) -> Vec<StartFault> {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(ROOT));
    assert_eq!(
        first_start(&sim.env(SEED), format),
        FIRST_START_RECORDS,
        "the clean run must finish"
    );
    faults_in(&sim.trace(), cuts)
}

/// Safety: no acknowledged record is lost. Liveness: a range whose first
/// start was interrupted anywhere, at any byte, OPENS on the next start.
/// Crash-recovery process, honest storage that keeps what it synced.
#[test]
fn sim_a_range_reopens_after_its_first_start_is_interrupted_anywhere() {
    for format in [RangeFormat::V1, RangeFormat::V2] {
        for fault in first_start_faults(format, |len| (0..=len).collect()) {
            let (sim, env, acked) = interrupted_first_start(format, fault);
            let context = format!("{format:?} {fault:?} seed={SEED:#x}");
            assert_next_start_opens(&sim, &env, format, acked, &context);
        }
    }
}

/// The same, with the start that follows the interrupted one interrupted too,
/// in all the same ways: what repairs a half-made first segment must itself
/// survive being cut short. Last, power is lost right after a repair that
/// finished: what it published must rest on what is on the disk.
#[test]
fn sim_a_range_reopens_after_the_repair_of_its_first_segment_is_interrupted_too() {
    let cuts = |len: usize| vec![0, 1, len / 2, len - 1, len];
    for format in [RangeFormat::V1, RangeFormat::V2] {
        for first in first_start_faults(format, cuts) {
            let context = format!("{format:?} {first:?} seed={SEED:#x}");
            let (sim, env, acked) = interrupted_first_start(format, first);
            let restart_begins = sim.op_count();
            start_range(&env, format)
                .map(drop)
                .unwrap_or_else(|error| panic!("the range must reopen ({context}): {error}"));
            let restart: Vec<_> = sim
                .trace()
                .into_iter()
                .filter(|entry| entry.index >= restart_begins)
                .collect();
            sim.crash();
            sim.reboot();
            assert_next_start_opens(
                &sim,
                &env,
                format,
                acked,
                &format!("{context}, then power loss after the repair"),
            );

            for second in faults_in(&restart, cuts) {
                let (sim, env, acked) = interrupted_first_start(format, first);
                // Whether this start got as far as opening does not matter;
                // the next one has to.
                let _ = interrupt(&sim, second, || start_range(&env, format).map(drop));
                assert_next_start_opens(
                    &sim,
                    &env,
                    format,
                    acked,
                    &format!("{context}, then {second:?}"),
                );
            }
        }
    }
}

/// A roll killed before it synced its successor's header leaves a header that
/// reads back whole from the page cache and is on no disk. Repairing it must
/// not make the commit boundary durable first: power lost right after would
/// leave a boundary that vouches for a segment with no header, which nothing
/// repairs.
#[test]
fn sim_a_repaired_successor_header_reaches_the_disk_before_its_boundary() {
    let killed_roll = || {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new(ROOT));
        let env = sim.env(SEED);
        let mut set =
            SegmentSet::create_in(&env, Path::new(ROOT), range_descriptor(), range_config())
                .unwrap();
        append_range_record(&mut set, 0).unwrap();
        let roll_starts = sim.op_count();
        (sim, env, set, roll_starts)
    };
    let successor = Path::new(ROOT).join(format!("{}.active", vtop_log::segment_stem(1)));
    let header_sync = {
        let (sim, _, mut set, roll_starts) = killed_roll();
        set.roll(Uuid::from_u128(2)).unwrap();
        sim.trace()
            .into_iter()
            .find(|entry| {
                entry.index >= roll_starts
                    && entry.kind == TraceKind::HandleSyncData
                    && entry.path == successor
            })
            .expect("a roll syncs its successor's header")
            .index
    };

    for step in 0_u64.. {
        let context = format!("power loss at step {step} of the reopen seed={SEED:#x}");
        let (sim, env, mut set, _) = killed_roll();
        sim.set_fault(FaultPlan::FailOpsFrom {
            op: header_sync,
            kind: std::io::ErrorKind::Other,
        });
        assert!(set.roll(Uuid::from_u128(2)).is_err(), "{context}");
        drop(set);
        sim.set_fault(FaultPlan::CrashBefore(sim.op_count() + step));
        let reopened = SegmentSet::open_in(&env, Path::new(ROOT)).map(drop);
        let finished = !sim.has_crashed();
        if finished {
            reopened.unwrap_or_else(|error| panic!("the roll must be repaired: {error}"));
            break;
        }
        sim.reboot();
        match SegmentSet::open_in(&env, Path::new(ROOT)) {
            Ok(Some(set)) => assert_eq!(set.next_offset(), 1, "{context}"),
            Ok(None) => panic!("the range disappeared ({context})"),
            // The successor's name never reached the disk: a sealed range
            // with no tail, which its writer continues.
            Err(LogError::TailSealedWithoutSuccessor { .. }) => {}
            Err(error) => panic!("the range must reopen ({context}): {error}"),
        }
    }
}
