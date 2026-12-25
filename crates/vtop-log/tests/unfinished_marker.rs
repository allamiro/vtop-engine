//! A read that fails once while a range opens beside the marker of an
//! unfinished cut or retention (#727).
//!
//! The marker names files to delete. A range that opens without having acted on
//! it takes records, and the next open deletes them with the rest.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use uuid::Uuid;
use vtop_log::env::{DirEntryInfo, Env, OpenMode, Storage, StorageFile};
use vtop_log::sim::{FaultPlan, SimDiskState, SimStorage, TraceKind};
use vtop_log::*;

const ROOT: &str = "/log";
const TRUNCATE_MARKER: &str = "range.truncate-intent";
const RETENTION_MARKER: &str = "range.retention-intent";

fn record(sequence: u64) -> LogRecord {
    LogRecord {
        producer_id: Uuid::from_u128(1),
        producer_epoch: 0,
        sequence,
        timestamp_millis: 0,
        attributes: 0,
        key: Vec::new(),
        value: format!("record-{sequence}").into_bytes(),
    }
}

fn path(name: &str) -> PathBuf {
    Path::new(ROOT).join(name)
}

/// Seven records: three sealed segments of two, and a tail with one.
fn filled(env: &Env, v2: bool) -> SegmentSet {
    let (segment_id, topic) = (Uuid::from_u128(2), "events.v1".to_owned());
    let lineage = RangeLineage::root(Uuid::from_u128(3));
    let mut set = if v2 {
        let descriptor = SegmentDescriptorV2 {
            segment_id,
            topic,
            topic_epoch: 1,
            lineage,
            base_offset: 0,
            segment_generation: 0,
            creation_node_id: Uuid::from_u128(4),
            creation_fencing_epoch: 1,
        };
        let config = SegmentConfigV2 {
            max_segment_records: 2,
            ..SegmentConfigV2::default()
        };
        SegmentSet::create_v2_in(env, ROOT, descriptor, config).unwrap()
    } else {
        let descriptor = SegmentDescriptor {
            segment_id,
            topic,
            topic_epoch: 1,
            lineage,
            base_offset: 0,
        };
        let config = SegmentConfig {
            max_segment_records: 2,
            ..SegmentConfig::default()
        };
        SegmentSet::create_in(env, ROOT, descriptor, config).unwrap()
    };
    for sequence in 0..7 {
        set.append_group_minting(&[record(sequence)], Durability::Fsync)
            .unwrap();
    }
    set
}

/// The disks that a power loss inside `change` leaves with `marker` on them.
fn interrupted(v2: bool, marker: &str, change: impl Fn(&mut SegmentSet)) -> Vec<SimDiskState> {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(ROOT));
    drop(filled(&sim.env(1), v2));
    let whole = sim.snapshot();
    let open = || {
        sim.restore(&whole);
        let set = SegmentSet::open_in(&sim.env(2), ROOT).unwrap().unwrap();
        (set, sim.op_count())
    };
    let (mut set, first) = open();
    change(&mut set);
    let last = sim.op_count();
    let mut disks: Vec<SimDiskState> = Vec::new();
    for op in first..last {
        let (mut set, _) = open();
        sim.set_fault(FaultPlan::CrashBefore(op));
        change(&mut set);
        drop(set);
        sim.reboot();
        let disk = sim.snapshot();
        if disk.files.contains_key(&path(marker)) && !disks.contains(&disk) {
            disks.push(disk);
        }
    }
    assert!(!disks.is_empty(), "no crash left {marker}");
    disks
}

fn cut(set: &mut SegmentSet) {
    let _ = set.truncate_to(4);
}

fn reclaim(set: &mut SegmentSet) {
    let policy = RetentionPolicy { max_total_bytes: 1 };
    let _ = set.retain(&policy, 4);
}

/// The values from `from` to the end of the range.
fn values(set: &mut SegmentSet, from: u64) -> Vec<String> {
    let end = set.next_offset();
    let batch = set
        .fetch_through(from, usize::MAX, usize::MAX, end)
        .unwrap();
    assert_eq!(batch.next_offset, end);
    let text = |fetched: FetchedRecord| String::from_utf8(fetched.record.value).unwrap();
    batch.records.into_iter().map(text).collect()
}

/// Every operation of an open fails once. If the range opens all the same, a
/// record is committed to it. Then it is opened again, without a fault: the
/// cut is done, and that record is there.
#[test]
fn a_cut_finished_late_never_takes_records_acknowledged_since() {
    for v2 in [false, true] {
        let sim = SimStorage::new();
        for disk in interrupted(v2, TRUNCATE_MARKER, cut) {
            for adopt in [false, true] {
                let open = |env: &Env| {
                    if adopt {
                        SegmentSet::adopt_in(env, ROOT, Uuid::from_u128(9))
                    } else {
                        SegmentSet::open_in(env, ROOT).map(|set| set.expect("a range"))
                    }
                };
                sim.restore(&disk);
                let _ = open(&sim.env(3));
                let trace = sim.trace();
                for entry in &trace {
                    let context = format!("v2={v2}, adopt={adopt}, failed: {entry:?}");
                    sim.restore(&disk);
                    let env = sim.env(3);
                    sim.set_fault(FaultPlan::FailOp {
                        op: entry.index,
                        kind: std::io::ErrorKind::Other,
                    });
                    let opened = open(&env);
                    sim.set_fault(FaultPlan::None);
                    let mut expected = Vec::new();
                    match opened {
                        Ok(mut set) => {
                            // As the producer of what is still there goes on.
                            let next = set.next_offset();
                            set.append_group_minting(&[record(next)], Durability::Fsync)
                                .unwrap();
                            expected.push((next, format!("record-{next}")));
                        }
                        Err(error) => {
                            if entry.kind == TraceKind::ReadFile
                                && entry.path == path(TRUNCATE_MARKER)
                            {
                                let LogError::Io { path: at, .. } = &error else {
                                    panic!("{context}: {error}");
                                };
                                assert_eq!(*at, entry.path, "{context}: {error}");
                            }
                        }
                    }
                    sim.crash();
                    sim.reboot();
                    let mut set = SegmentSet::open_in(&sim.env(4), ROOT)
                        .unwrap_or_else(|error| panic!("{context}: {error}"))
                        .expect("a range");
                    for (offset, value) in expected {
                        assert!(
                            set.next_offset() > offset,
                            "the record at {offset} was acknowledged, and the next open deleted \
                             it: the range ends at {} ({context})",
                            set.next_offset()
                        );
                        assert_eq!(values(&mut set, offset)[0], value, "{context}");
                        assert_eq!(offset, 4, "opened with the cut unfinished ({context})");
                    }
                    assert_eq!(
                        values(&mut set, 0)[..4],
                        ["record-0", "record-1", "record-2", "record-3"],
                        "{context}"
                    );
                    assert!(!sim.snapshot().files.contains_key(&path(TRUNCATE_MARKER)));
                }
            }
        }
    }
}

/// The same for a retention: the range never opens with it half done, and a
/// later pass does not write its own marker over one it could not read.
#[test]
fn a_retention_is_finished_before_the_range_opens() {
    for v2 in [false, true] {
        let sim = SimStorage::new();
        for disk in interrupted(v2, RETENTION_MARKER, reclaim) {
            sim.restore(&disk);
            SegmentSet::open_in(&sim.env(3), ROOT).unwrap().unwrap();
            for entry in sim.trace() {
                sim.restore(&disk);
                sim.set_fault(FaultPlan::FailOp {
                    op: entry.index,
                    kind: std::io::ErrorKind::Other,
                });
                if let Ok(Some(mut set)) = SegmentSet::open_in(&sim.env(3), ROOT) {
                    sim.set_fault(FaultPlan::None);
                    assert_eq!(set.base_offset(), 4, "v2={v2}, failed: {entry:?}");
                    assert_eq!(values(&mut set, 4), ["record-4", "record-5", "record-6"]);
                }
            }
        }
        // A pass that fails after its marker, then one that cannot read it.
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new(ROOT));
        drop(filled(&sim.env(1), v2));
        let whole = sim.snapshot();
        let pass = |set: &mut SegmentSet, floor| {
            let policy = RetentionPolicy { max_total_bytes: 1 };
            set.retain(&policy, floor)
        };
        let fail = |op| FaultPlan::FailOp {
            op,
            kind: std::io::ErrorKind::Other,
        };
        let open = |env: &Env| SegmentSet::open_in(env, ROOT).unwrap().unwrap();
        sim.restore(&whole);
        let mut set = open(&sim.env(2));
        let from = sim.op_count() as usize;
        pass(&mut set, 4).unwrap();
        for entry in &sim.trace()[from..] {
            sim.restore(&whole);
            let mut set = open(&sim.env(2));
            sim.set_fault(fail(entry.index));
            let _ = pass(&mut set, 4);
            // The first thing a pass does is to look for a marker, then read it.
            sim.set_fault(fail(sim.op_count() + 1));
            let _ = pass(&mut set, 6);
            sim.set_fault(FaultPlan::None);
            drop(set);
            let mut set = SegmentSet::open_in(&sim.env(3), ROOT)
                .unwrap_or_else(|error| panic!("v2={v2}, failed: {entry:?}: {error}"))
                .unwrap();
            let base = set.base_offset() as usize;
            assert_eq!(values(&mut set, base as u64).len(), 7 - base);
        }
    }
}

/// The write of the marker can have failed at its last step, the sync of the
/// directory. The marker reads back then, and a power loss can take it. So it is
/// synced before the first file goes: a range with half of its files deleted
/// and no marker does not open again.
#[test]
fn a_marker_is_on_the_disk_before_a_file_it_names_is_deleted() {
    type Change = fn(&mut SegmentSet);
    let changes: [(&str, Change); 2] = [(TRUNCATE_MARKER, cut), (RETENTION_MARKER, reclaim)];
    for v2 in [false, true] {
        for (marker, change) in changes {
            let mut deleted = 0;
            for disk in interrupted(v2, marker, change) {
                let sim = SimStorage::new();
                sim.restore(&disk);
                SegmentSet::open_in(&sim.env(3), ROOT).unwrap().unwrap();
                let trace = sim.trace();
                let first = |kind| trace.iter().position(|entry| entry.kind == kind);
                let removed = first(TraceKind::RemoveFile).expect("the marker goes at least");
                deleted += u32::from(trace[removed].path != path(marker));
                let synced = first(TraceKind::SyncDir);
                assert!(
                    synced.is_some_and(|synced| synced < removed),
                    "NOT SYNCED: {marker}, v2={v2}: {:?}",
                    trace[removed]
                );
            }
            assert!(deleted > 0, "no case deletes a file of {marker}, v2={v2}");
        }
    }
}

/// The disk gives other bytes for the marker the first time it is read, and
/// the right ones after that. The first read makes it damaged, so the cut is
/// not finished; the range must not open for that.
#[test]
fn a_marker_that_reads_differently_the_second_time_does_not_open_the_range() {
    for marker in [TRUNCATE_MARKER, RETENTION_MARKER] {
        let change: fn(&mut SegmentSet) = if marker == TRUNCATE_MARKER {
            cut
        } else {
            reclaim
        };
        for disk in interrupted(true, marker, change) {
            let sim = SimStorage::new();
            sim.restore(&disk);
            let mut env = sim.env(3);
            env.storage = Arc::new(OneBadRead {
                inner: sim.clone(),
                marker: path(marker),
                bad: AtomicBool::new(true),
            });
            let error = SegmentSet::open_in(&env, ROOT)
                .err()
                .unwrap_or_else(|| panic!("opened with {marker} unfinished"));
            assert!(error.to_string().contains(marker), "{error}");
            let set = SegmentSet::open_in(&env, ROOT).unwrap().unwrap();
            let done = if marker == TRUNCATE_MARKER {
                (0, 4)
            } else {
                (4, 7)
            };
            assert_eq!((set.base_offset(), set.next_offset()), done);
        }
    }
}

/// The first read of `marker` has one bit flipped.
struct OneBadRead {
    inner: SimStorage,
    marker: PathBuf,
    bad: AtomicBool,
}

impl Storage for OneBadRead {
    fn open(&self, path: &Path, mode: OpenMode) -> std::io::Result<Box<dyn StorageFile>> {
        self.inner.open(path, mode)
    }
    fn read(&self, path: &Path) -> std::io::Result<Vec<u8>> {
        let mut bytes = self.inner.read(path)?;
        if path == self.marker && self.bad.swap(false, Ordering::SeqCst) {
            bytes[0] ^= 1;
        }
        Ok(bytes)
    }
    fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        self.inner.rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> std::io::Result<()> {
        self.inner.remove_file(path)
    }
    fn exists(&self, path: &Path) -> std::io::Result<bool> {
        self.inner.exists(path)
    }
    fn read_dir(&self, path: &Path) -> std::io::Result<Vec<DirEntryInfo>> {
        self.inner.read_dir(path)
    }
    fn sync_dir(&self, path: &Path) -> std::io::Result<()> {
        self.inner.sync_dir(path)
    }
}
