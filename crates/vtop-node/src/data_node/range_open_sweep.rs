//! A data directory reopens after a crash at every point of what changes its
//! segment files (#727).
//!
//! A node refuses a directory whose small files say that records were there
//! and whose log does not hold them: no segment files beside a file only an
//! opened range writes, or a log that ends below its own committed floor. That
//! is right only if no crash leaves such a directory. Swept here, on both
//! formats: creating a range and serving from it, cutting its log back to zero
//! and back to the mark, retention, and `vtopctl node repair`. The creation is
//! also cut short a second time, while the next start repairs it.
//!
//! Crash-recovery process on an honest disk that keeps what it synced. A fault
//! is a power loss before an operation or inside a write, or a kill before an
//! operation, after which the page cache survives.
//!
//! Two crashes of a segment roll already kept a node down before that refusal
//! existed, and still do: see [`refused_after_a_roll`]. The sweeps accept those
//! two refusals, by name, and no other.

use super::*;
use crate::config::SegmentFormatConfig;
use std::io::Write as _;
use vtop_broker::committed_floor::CommittedFloorFile;
use vtop_broker::fencing_epochs::{
    install_transferred_history, BreakMarker, EpochStart, FencingEpochJournal,
};
use vtop_log::env::OpenMode;
use vtop_log::sim::{FaultPlan, SimStorage, TraceEntry, TraceKind};
use vtop_log::{
    sealed_artifact_path, RetentionPolicy, SegmentPresence, SegmentReceiver, TransferArtifact,
};
use vtop_protocol::{CommittedHwmUpdate, ProduceRecord, ReplicaAppendRequest};

const SEED: u64 = 0x5eed_0727;
const DIR: &str = "/node";
const EPOCH: u64 = 18;
const FORMATS: [SegmentFormatConfig; 2] = [SegmentFormatConfig::V1, SegmentFormatConfig::V2];

fn range() -> RangeIdentity {
    RangeIdentity {
        topic: "events.v1".to_owned(),
        topic_epoch: 1,
        range_id: Uuid::from_u128(0xC1),
        range_generation: 0,
    }
}

fn first_segment(format: SegmentFormatConfig) -> FirstSegment {
    FirstSegment::new(
        Uuid::from_u128(0xE1),
        &range(),
        SegmentRoll {
            max_bytes: 4096,
            // Small enough that every sweep crosses rolls.
            max_records: 2,
            max_group_bytes: 2048,
            max_record_bytes: 1024,
        },
        RangeCreation {
            format,
            node_uuid: Uuid::from_u128(1),
            fencing_epoch: EPOCH,
        },
    )
}

fn path(name: &str) -> PathBuf {
    Path::new(DIR).join(name)
}

/// What a start of a data node opens.
fn start(env: &Env, format: SegmentFormatConfig) -> Result<InProcessFollower, String> {
    let (set, _) = open_segments(env, Path::new(DIR), first_segment(format), &range())?;
    let floor = CommittedFloorFile::open_in(env, path("committed-floor"))
        .map_err(|error| error.to_string())?;
    let node = InProcessFollower::new(
        Uuid::from_u128(1),
        set,
        ProducerEpochJournal::open_in(env, path("epochs")).map_err(|error| error.to_string())?,
        range(),
        EPOCH,
        MetaFencingEpoch::new(EPOCH),
        ClusterCommittedOffset::new(floor.floor()),
    )
    .map_err(|error| error.to_string())?;
    node.set_fencing_epoch_journal(
        FencingEpochJournal::open_in(env, path("fencing-epochs"))
            .map_err(|error| error.to_string())?,
    );
    node.set_committed_floor(floor);
    Ok(node)
}

/// The record at `offset`, whose producer sequence is its offset too.
fn append(node: &InProcessFollower, offset: u64) -> Result<(), String> {
    node.apply_append(&ReplicaAppendRequest {
        range: range(),
        fencing_epoch: EPOCH,
        leader_node_id: Uuid::from_u128(2),
        expected_base_offset: offset,
        producer_id: Uuid::from_u128(0xB1),
        producer_epoch: 1,
        first_sequence: offset,
        records: vec![ProduceRecord {
            timestamp_millis: 1_000,
            key: b"k".to_vec(),
            value: format!("record-{offset}").into_bytes(),
        }],
    })
    .map(drop)
    .map_err(|(code, reason)| format!("{code:?}: {reason}"))
}

fn mark(node: &InProcessFollower, offset: u64) -> Result<(), String> {
    node.observe_hwm(&CommittedHwmUpdate {
        range: range(),
        fencing_epoch: EPOCH,
        committed_high_watermark: offset,
    })
    .map_err(|(code, reason)| format!("{code:?}: {reason}"))
}

fn cut(node: &InProcessFollower, offset: u64) -> Result<(), String> {
    node.truncate_to(offset)
        .map(drop)
        .map_err(|error| error.to_string())
}

fn serve(node: &InProcessFollower) -> Result<(), String> {
    for offset in 0..5 {
        append(node, offset)?;
    }
    mark(node, 3)?;
    append(node, 5)?;
    mark(node, 6)?;
    node.quiesce().map(drop).map_err(|error| error.to_string())
}

fn cut_to_zero(node: &InProcessFollower) -> Result<(), String> {
    for offset in 0..5 {
        append(node, offset)?;
    }
    cut(node, 0)?;
    append(node, 0)?;
    mark(node, 1)?;
    append(node, 1)
}

fn cut_to_the_mark(node: &InProcessFollower) -> Result<(), String> {
    for offset in 0..5 {
        append(node, offset)?;
    }
    mark(node, 4)?;
    append(node, 5)?;
    append(node, 6)?;
    // Removes the tail and the sealed segment before it.
    cut(node, 4)?;
    append(node, 4)
}

fn retain(node: &InProcessFollower) -> Result<(), String> {
    node.set_retention(Some(RetentionPolicy {
        // Room for the tail and a sealed segment, not for every record.
        max_total_bytes: 500,
    }));
    for offset in 0..9 {
        append(node, offset)?;
        mark(node, offset + 1)?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug)]
enum Fault {
    PowerLossBefore(u64),
    PowerLossDuringWrite { op: u64, byte_cut: usize },
    KilledBefore(u64),
}

/// Whether `fault` hits a segment roll: after the old tail became a sealed
/// segment and before the new one has its commit boundary.
fn hits_a_roll(trace: &[TraceEntry], fault: Fault) -> bool {
    let (Fault::PowerLossBefore(op)
    | Fault::PowerLossDuringWrite { op, .. }
    | Fault::KilledBefore(op)) = fault;
    let mut rolling = false;
    for entry in trace.iter().take_while(|entry| entry.index < op) {
        if entry.kind == TraceKind::Rename {
            let name = entry.path.file_name().unwrap().to_str().unwrap();
            rolling = name.ends_with(".active") || (rolling && !name.contains(".commit."));
        }
    }
    rolling
}

fn faults_in(trace: &[TraceEntry]) -> Vec<Fault> {
    let mut faults = Vec::new();
    for entry in trace {
        faults.push(Fault::PowerLossBefore(entry.index));
        faults.push(Fault::KilledBefore(entry.index));
        if entry.kind == TraceKind::HandleWrite && entry.len > 1 {
            let len = entry.len as usize;
            let mut cuts = vec![1, len / 2, len - 1];
            cuts.dedup();
            faults.extend(
                cuts.into_iter()
                    .map(|byte_cut| Fault::PowerLossDuringWrite {
                        op: entry.index,
                        byte_cut,
                    }),
            );
        }
    }
    faults
}

fn new_disk() -> (SimStorage, Env) {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(DIR));
    let env = sim.env(SEED);
    (sim, env)
}

/// Run `work` on a new disk under `fault`, leaving it as a restart finds it.
/// How far the work got does not matter.
fn interrupted(fault: Fault, work: impl FnOnce(&Env) -> Result<(), String>) -> (SimStorage, Env) {
    let (sim, env) = new_disk();
    sim.set_fault(match fault {
        Fault::PowerLossBefore(op) => FaultPlan::CrashBefore(op),
        Fault::PowerLossDuringWrite { op, byte_cut } => {
            FaultPlan::CrashDuringWrite { op, byte_cut }
        }
        Fault::KilledBefore(op) => FaultPlan::FailOpsFrom {
            op,
            kind: std::io::ErrorKind::Other,
        },
    });
    let _ = work(&env);
    if matches!(fault, Fault::KilledBefore(_)) {
        sim.set_fault(FaultPlan::None);
    } else {
        assert!(sim.has_crashed(), "{fault:?} did not trigger");
        sim.reboot();
    }
    (sim, env)
}

/// What a crash in the middle of a roll leaves, and a start refuses.
#[derive(Debug, PartialEq, Eq)]
enum AfterARoll {
    /// The old tail is sealed and there is no new one.
    NoTail,
    /// Nearly all of the new tail's header was written. A shorter piece is
    /// recognised and removed; one this long is kept as evidence (#410).
    HeaderCutLate,
}

fn refused_after_a_roll(refusal: &str) -> Option<AfterARoll> {
    let first = segment_path(0);
    if refusal.contains("its tail was sealed without a successor") {
        Some(AfterARoll::NoTail)
    } else if refusal.contains("quarantined")
        && refusal.contains("incomplete segment header")
        && !refusal.contains(first.to_str().unwrap())
    {
        Some(AfterARoll::HeaderCutLate)
    } else {
        None
    }
}

fn segment_path(base_offset: u64) -> PathBuf {
    path(&format!("{}.active", vtop_log::segment_stem(base_offset)))
}

/// The node starts and takes the next record. After a crash in a roll it may
/// refuse instead; then giving the range a new tail is all it needs, so
/// nothing was lost and the refusal is not the one for lost records.
fn assert_starts_and_serves(
    env: &Env,
    format: SegmentFormatConfig,
    context: &str,
) -> Option<AfterARoll> {
    let started = start(env, format);
    let left = started
        .as_ref()
        .err()
        .and_then(|refusal| refused_after_a_roll(refusal));
    let started = match left {
        None => started,
        Some(AfterARoll::HeaderCutLate) => return left,
        Some(AfterARoll::NoTail) => {
            let refusal = started.err().unwrap_or_default();
            assert!(
                refusal.contains("`vtopctl node repair --seal-tail`"),
                "the operator is not told what to do ({context}): {refusal}"
            );
            SegmentSet::adopt_in(env, DIR, Uuid::from_u128(0xEB))
                .unwrap_or_else(|error| panic!("the range takes no new tail ({context}): {error}"));
            start(env, format)
        }
    };
    let node =
        started.unwrap_or_else(|error| panic!("the node must start again ({context}): {error}"));
    let next = node.next_offset();
    append(&node, next)
        .unwrap_or_else(|error| panic!("nothing is accepted at {next} ({context}): {error}"));
    left
}

type Life = fn(&InProcessFollower) -> Result<(), String>;

/// Every crash point of a node that starts on an empty disk and does `life`.
/// `twice` also loses power at every operation of the start after the crash.
/// A crash may leave the range without a usable tail only inside a roll.
fn sweep(name: &str, life: Life, twice: bool, expect: impl Fn(&InProcessFollower)) {
    for format in FORMATS {
        let live = |env: &Env| start(env, format).and_then(|node| life(&node));
        let (sim, env) = new_disk();
        live(&env).unwrap_or_else(|error| panic!("{name}, {format:?}, no fault: {error}"));
        let trace = sim.trace();
        expect(&start(&env, format).unwrap());

        for fault in faults_in(&trace) {
            let context = format!("{name}, {format:?}, {fault:?}, seed {SEED:#x}");
            let (_sim, env) = interrupted(fault, live);
            let left = assert_starts_and_serves(&env, format, &context);
            assert!(
                left.is_none() || hits_a_roll(&trace, fault),
                "no roll was under way, and there is no usable tail: {left:?} ({context})"
            );
            if !twice {
                continue;
            }
            for step in 0_u64.. {
                let (sim, env) = interrupted(fault, live);
                sim.set_fault(FaultPlan::CrashBefore(sim.op_count() + step));
                drop(start(&env, format));
                if !sim.has_crashed() {
                    break;
                }
                sim.reboot();
                let context = format!("{context}, then power loss at step {step} of the start");
                let left = assert_starts_and_serves(&env, format, &context);
                assert_eq!(left, None, "a start rolls nothing ({context})");
            }
        }
    }
}

#[test]
fn a_crash_while_a_range_is_created_or_served_is_not_taken_for_lost_records() {
    sweep(
        "first start",
        |_| Ok(()),
        true,
        |node| {
            assert_eq!(node.next_offset(), 0);
        },
    );
    sweep("serving", serve, false, |node| {
        assert_eq!(node.next_offset(), 6);
        assert_eq!(node.cluster_committed().get(), 6);
    });
}

#[test]
fn a_crash_while_the_log_is_cut_is_not_taken_for_lost_records() {
    sweep("cut to zero", cut_to_zero, false, |node| {
        assert_eq!(node.next_offset(), 2);
    });
    sweep("cut to the mark", cut_to_the_mark, false, |node| {
        assert_eq!(node.next_offset(), 5);
        assert_eq!(node.cluster_committed().get(), 4);
    });
}

#[test]
fn a_crash_during_retention_is_not_taken_for_lost_records() {
    sweep("retention", retain, false, |node| {
        assert_eq!(node.next_offset(), 9);
        assert!(node.sealed_prefix_end().is_some());
    });
    // The sweep is worth something only if segments were deleted.
    for format in FORMATS {
        let (_sim, env) = new_disk();
        retain(&start(&env, format).unwrap()).unwrap();
        let set = SegmentSet::open_in(&env, DIR).unwrap().unwrap();
        assert!(
            set.base_offset() > 0,
            "{format:?}: retention deleted nothing"
        );
    }
}

/// One sealed segment as a leader serves it to a repair.
struct Served {
    base_offset: u64,
    segment_id: Uuid,
    artifacts: Vec<(TransferArtifact, Vec<u8>)>,
}

/// A leader's log of five records, its tail sealed for the repair.
fn served(format: SegmentFormatConfig) -> Vec<Served> {
    let (_sim, env) = new_disk();
    let node = start(&env, format).unwrap();
    for offset in 0..5 {
        append(&node, offset).unwrap();
    }
    drop(node);
    let mut set = SegmentSet::open_in(&env, DIR).unwrap().unwrap();
    set.roll(Uuid::from_u128(0xE9)).unwrap();
    set.sealed()
        .iter()
        .map(|segment| Served {
            base_offset: segment.base_offset(),
            segment_id: segment.segment_id(),
            artifacts: [
                TransferArtifact::Segment,
                TransferArtifact::Manifest,
                TransferArtifact::Producers,
            ]
            .into_iter()
            .filter_map(|artifact| {
                let path = sealed_artifact_path(segment.path(), artifact).unwrap();
                let bytes = env.storage.read(&path).ok()?;
                Some((artifact, bytes))
            })
            .collect(),
        })
        .collect()
}

/// The steps of `vtopctl node repair` that write the destination, in its
/// order (`node_tools::repair`), beginning with its marker. Run again, it
/// resumes, and it leaves a directory that already has a tail alone.
fn repair(env: &Env, source: &[Served]) -> Result<(), String> {
    let text = |error: vtop_log::LogError| error.to_string();
    let entries = env
        .storage
        .read_dir(Path::new(DIR))
        .map_err(|error| error.to_string())?;
    if entries
        .iter()
        .any(|entry| entry.path.extension().is_some_and(|name| name == "active"))
    {
        return Ok(());
    }
    env.storage
        .open(&path(vtop_log::REPAIR_OWNER_MARKER), OpenMode::CreateAppend)
        .and_then(|mut marker| {
            marker.write_all(b"vtop repair destination\n")?;
            marker.sync_data()
        })
        .and_then(|()| env.storage.sync_dir(Path::new(DIR)))
        .map_err(|error| error.to_string())?;
    let receiver = SegmentReceiver::open(env, DIR).map_err(text)?;
    for segment in source {
        match receiver
            .presence(segment.base_offset, segment.segment_id)
            .map_err(text)?
        {
            SegmentPresence::Matching => continue,
            SegmentPresence::Foreign => receiver.discard(segment.base_offset).map_err(text)?,
            SegmentPresence::Absent => {}
        }
        let mut staged = receiver.begin(segment.base_offset).map_err(text)?;
        for (artifact, bytes) in &segment.artifacts {
            staged.append_artifact(*artifact, bytes).map_err(text)?;
            staged.finish_artifact(*artifact).map_err(text)?;
        }
        staged.install().map_err(text)?;
    }
    let history = [EpochStart {
        epoch: EPOCH,
        start_offset: 0,
    }];
    let journal = path("fencing-epochs");
    install_transferred_history(env, &journal, &history, 5).map_err(|error| error.to_string())?;
    BreakMarker::beside(env, &journal)
        .clear()
        .map_err(|error| error.to_string())?;
    SegmentSet::adopt_in(env, DIR, Uuid::from_u128(0xEA))
        .map(drop)
        .map_err(text)
}

/// A repair cut short anywhere is finished by running it again, and the node
/// then starts with every record. A node started on the unfinished directory
/// instead never starts with fewer, and the refusal is not the one for lost
/// segment files. A directory the repair left no trace in is an empty one.
#[test]
fn a_crash_during_a_repair_does_not_look_like_lost_segment_files() {
    for format in FORMATS {
        let source = served(format);
        let work = |env: &Env| repair(env, &source);
        let (sim, env) = new_disk();
        work(&env).unwrap();
        let trace = sim.trace();
        assert_eq!(start(&env, format).unwrap().next_offset(), 5);

        for fault in faults_in(&trace) {
            let context = format!("{format:?}, {fault:?}, seed {SEED:#x}");
            let (_sim, env) = interrupted(fault, work);
            let untouched = env.storage.read_dir(Path::new(DIR)).unwrap().is_empty();
            match start(&env, format) {
                Ok(node) => assert!(
                    untouched || node.next_offset() == 5,
                    "started on an unfinished repair with {} of 5 records ({context})",
                    node.next_offset()
                ),
                Err(refusal) => {
                    for lost in ["holds no segment files", "ends at offset"] {
                        assert!(!refusal.contains(lost), "{context}: {refusal}");
                    }
                }
            }

            let (_sim, env) = interrupted(fault, work);
            let mut started = Err("never repaired".to_owned());
            for _ in 0..2 {
                repair(&env, &source)
                    .unwrap_or_else(|error| panic!("the repair must resume ({context}): {error}"));
                started = start(&env, format);
                if started.is_ok() {
                    break;
                }
            }
            // The one directory another run does not finish. The operator is
            // told to repair into a new one.
            if started
                .as_ref()
                .err()
                .and_then(|refusal| refused_after_a_roll(refusal))
                == Some(AfterARoll::HeaderCutLate)
            {
                assert!(
                    matches!(fault, Fault::PowerLossDuringWrite { .. }),
                    "{context}"
                );
                continue;
            }
            let node = started.unwrap_or_else(|error| {
                panic!("the repaired node must start ({context}): {error}")
            });
            assert_eq!(node.next_offset(), 5, "{context}");
        }
    }
}

const TRUNCATE_MARKER: &str = "range.truncate-intent";

fn fail_once(op: u64) -> FaultPlan {
    FaultPlan::FailOp {
        op,
        kind: std::io::ErrorKind::Other,
    }
}

/// The operations of a start on `disk`, and what it ends in.
fn operations_of_a_start(
    sim: &SimStorage,
    disk: &vtop_log::sim::SimDiskState,
    format: SegmentFormatConfig,
) -> (Vec<TraceEntry>, Result<u64, String>) {
    sim.restore(disk);
    let started = start(&sim.env(SEED), format).map(|node| node.next_offset());
    (sim.trace(), started)
}

/// A power loss inside a cut, then a start whose read of the cut's marker
/// fails. If the node started all the same, it would take records behind the
/// ones the cut removes, and lose them at the next start.
#[test]
fn a_node_does_not_start_on_a_cut_whose_marker_it_could_not_read() {
    for format in FORMATS {
        let (sim, env) = new_disk();
        let node = start(&env, format).unwrap();
        for offset in 0..5 {
            append(&node, offset).unwrap();
        }
        cut(&node, 2).unwrap();
        let trace = sim.trace();
        let published = trace
            .iter()
            .find(|entry| {
                entry.kind == TraceKind::Rename
                    && entry.path.to_string_lossy().contains(TRUNCATE_MARKER)
            })
            .expect("the cut writes a marker");
        // After the rename and the sync of the directory.
        let (sim, env) = interrupted(Fault::PowerLossBefore(published.index + 2), |env| {
            let node = start(env, format)?;
            for offset in 0..5 {
                append(&node, offset)?;
            }
            cut(&node, 2)
        });
        assert!(env.storage.exists(&path(TRUNCATE_MARKER)).unwrap());
        let disk = sim.snapshot();
        let (trace, _) = operations_of_a_start(&sim, &disk, format);
        let read = trace
            .iter()
            .find(|entry| entry.kind == TraceKind::ReadFile && entry.path == path(TRUNCATE_MARKER))
            .expect("a start reads the marker");
        for mark_stored in [false, true] {
            sim.restore(&disk);
            sim.set_fault(fail_once(read.index));
            let started = start(&sim.env(SEED), format);
            sim.set_fault(FaultPlan::None);
            let mut held = 2;
            match started {
                Ok(node) => {
                    held = node.next_offset() + 1;
                    append(&node, held - 1).unwrap();
                    if mark_stored {
                        mark(&node, held).unwrap();
                        node.quiesce().unwrap();
                    }
                }
                Err(error) => assert!(error.contains(TRUNCATE_MARKER), "{error}"),
            }
            sim.crash();
            sim.reboot();
            let node = start(&sim.env(SEED), format).unwrap_or_else(|error| {
                panic!("acknowledged up to {held}, mark stored: {mark_stored}: {error}")
            });
            assert!(
                node.next_offset() >= held,
                "this replica acknowledged records up to {held}, mark stored: {mark_stored}, and \
                 starts with a log that ends at {}",
                node.next_offset()
            );
        }
    }
}

/// The mark is read more than once at a start. Whichever read fails, a log
/// that ends below it does not start, and a whole one keeps it.
#[test]
fn a_mark_that_cannot_be_read_is_not_taken_for_an_absent_one() {
    for format in FORMATS {
        let (sim, env) = new_disk();
        let node = start(&env, format).unwrap();
        for offset in 0..2 {
            append(&node, offset).unwrap();
        }
        drop(node);
        let mut short = sim.snapshot();
        let node = start(&env, format).unwrap();
        for offset in 2..5 {
            append(&node, offset).unwrap();
        }
        mark(&node, 4).unwrap();
        node.quiesce().unwrap();
        drop(node);
        let whole = sim.snapshot();
        let stored = whole.files[&path("committed-floor")].clone();
        short.files.insert(path("committed-floor"), stored);

        let (trace, refused) = operations_of_a_start(&sim, &short, format);
        assert!(refused.unwrap_err().contains("ends at offset 2"));
        for entry in &trace {
            sim.restore(&short);
            sim.set_fault(fail_once(entry.index));
            if let Ok(node) = start(&sim.env(SEED), format) {
                panic!(
                    "{format:?}: a log that ends at {} started below its mark of 4 (failed: \
                     {entry:?})",
                    node.next_offset()
                );
            }
        }

        let (trace, started) = operations_of_a_start(&sim, &whole, format);
        assert_eq!(started, Ok(5));
        for entry in &trace {
            let context = format!("{format:?}, failed: {entry:?}");
            sim.restore(&whole);
            sim.set_fault(fail_once(entry.index));
            let Ok(node) = start(&sim.env(SEED), format) else {
                continue;
            };
            sim.set_fault(FaultPlan::None);
            assert!(
                cut(&node, 2).is_err(),
                "cut acknowledged records ({context})"
            );
            let floor = CommittedFloorFile::open_in(&sim.env(SEED), path("committed-floor"));
            assert_eq!(floor.unwrap().floor(), 4, "{context}");
        }
    }
}
