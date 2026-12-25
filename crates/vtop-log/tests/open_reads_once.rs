//! Opening a range reads it once, and finds what reading it twice found.
//!
//! A range is opened at every change of role, and does not serve until that is
//! done, so each pass over it is time without a leader.

use std::collections::BTreeMap;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use uuid::Uuid;
use vtop_log::env::{DirEntryInfo, Env, OpenMode, Storage, StorageFile};
use vtop_log::sim::{FaultPlan, SimDiskState, SimStorage};
use vtop_log::{
    ActiveSegment, Durability, LogError, LogRecord, RangeLineage, RollThresholds, SegmentConfig,
    SegmentConfigV2, SegmentDescriptor, SegmentDescriptorV2, SegmentSet,
};

const ROOT: &str = "/log";
const SEED: u64 = 0x5eed_00c2;
const EMFILE: i32 = 24;

type Hook = Box<dyn FnOnce() + Send>;

/// A storage that counts what is read through it, may limit how many files are
/// open at once, and can run something at one point of an open.
struct Watched {
    inner: Arc<dyn Storage>,
    read: Arc<AtomicU64>,
    open: Arc<AtomicUsize>,
    most_open: usize,
    after_discovery: Mutex<Option<Hook>>,
}

struct WatchedFile {
    inner: Box<dyn StorageFile>,
    read: Arc<AtomicU64>,
    open: Arc<AtomicUsize>,
}

impl Drop for WatchedFile {
    fn drop(&mut self) {
        self.open.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Read for WatchedFile {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let count = self.inner.read(buffer)?;
        self.read.fetch_add(count as u64, Ordering::SeqCst);
        Ok(count)
    }
}

impl Write for WatchedFile {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.inner.write(buffer)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl Seek for WatchedFile {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.inner.seek(position)
    }
}

impl StorageFile for WatchedFile {
    fn sync_data(&mut self) -> io::Result<()> {
        self.inner.sync_data()
    }
    fn set_len(&mut self, len: u64) -> io::Result<()> {
        self.inner.set_len(len)
    }
    fn len(&self) -> io::Result<u64> {
        self.inner.len()
    }
}

impl Watched {
    fn one_more_file(&self) -> io::Result<()> {
        if self.open.load(Ordering::SeqCst) >= self.most_open {
            return Err(io::Error::from_raw_os_error(EMFILE));
        }
        Ok(())
    }
}

impl Storage for Watched {
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Box<dyn StorageFile>> {
        self.one_more_file()?;
        let inner = self.inner.open(path, mode)?;
        self.open.fetch_add(1, Ordering::SeqCst);
        Ok(Box::new(WatchedFile {
            inner,
            read: Arc::clone(&self.read),
            open: Arc::clone(&self.open),
        }))
    }
    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        // A whole file is read through a descriptor too.
        self.one_more_file()?;
        let bytes = self.inner.read(path)?;
        self.read.fetch_add(bytes.len() as u64, Ordering::SeqCst);
        Ok(bytes)
    }
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.inner.rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.inner.remove_file(path)
    }
    fn exists(&self, path: &Path) -> io::Result<bool> {
        // An open asks for the marker of a roll once discovery has read the
        // range, and before the range is put together from it.
        if path
            .file_name()
            .is_some_and(|name| name == "range.roll-intent")
        {
            let hook = self.after_discovery.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        self.inner.exists(path)
    }
    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntryInfo>> {
        self.inner.read_dir(path)
    }
    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.inner.sync_dir(path)
    }
}

fn watched(sim: &SimStorage, most_open: usize, hook: Option<Hook>) -> (Env, Arc<AtomicU64>) {
    let mut env = sim.env(SEED);
    let read = Arc::new(AtomicU64::new(0));
    env.storage = Arc::new(Watched {
        inner: Arc::clone(&env.storage),
        read: Arc::clone(&read),
        open: Arc::new(AtomicUsize::new(0)),
        most_open,
        after_discovery: Mutex::new(hook),
    });
    (env, read)
}

fn record(sequence: u64, value_bytes: usize) -> LogRecord {
    LogRecord {
        producer_id: Uuid::from_u128(1),
        producer_epoch: 0,
        sequence,
        timestamp_millis: 0,
        attributes: 0,
        key: Vec::new(),
        value: vec![b'v'; value_bytes],
    }
}

fn create(env: &Env, v2: bool, max_segment_records: u64) -> SegmentSet {
    let (segment_id, topic) = (Uuid::from_u128(2), "events.v1".to_owned());
    let lineage = RangeLineage::root(Uuid::from_u128(3));
    if v2 {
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
            max_segment_records,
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
            max_segment_records,
            ..SegmentConfig::default()
        };
        SegmentSet::create_in(env, ROOT, descriptor, config).unwrap()
    }
}

/// `records` records, one at a time, in segments of `per_segment`.
fn range(v2: bool, records: u64, per_segment: u64, value_bytes: usize) -> SimStorage {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new(ROOT));
    let mut set = create(&sim.env(SEED), v2, per_segment);
    for sequence in 0..records {
        set.append_group_minting(&[record(sequence, value_bytes)], Durability::Fsync)
            .unwrap();
    }
    sim
}

fn files(sim: &SimStorage) -> BTreeMap<PathBuf, Vec<u8>> {
    sim.snapshot().files
}

fn size(sim: &SimStorage) -> u64 {
    files(sim).values().map(|bytes| bytes.len() as u64).sum()
}

fn open(env: &Env) -> Result<SegmentSet, LogError> {
    SegmentSet::open_in(env, ROOT).map(|set| set.expect("the directory holds a range"))
}

/// Every record the range serves.
fn records(set: &mut SegmentSet) -> Vec<(u64, LogRecord)> {
    let (mut at, end) = (set.base_offset(), set.next_offset());
    let mut found = Vec::new();
    while at < end {
        let batch = set.fetch_through(at, usize::MAX, usize::MAX, end).unwrap();
        assert!(
            batch.next_offset > at,
            "a fetch at {at} of {end} got nowhere"
        );
        at = batch.next_offset;
        found.extend(batch.records.into_iter().map(|it| (it.offset, it.record)));
    }
    found
}

/// Not more than the directory holds, and a hundredth for what is small and
/// read twice, the markers and commit boundaries.
fn assert_read_once(read: u64, size: u64, what: &str) {
    assert!(
        read <= size + size / 100,
        "{what}: {read} bytes were read to open {size}"
    );
    assert!(
        read > size / 2,
        "{what}: {read} of {size} bytes were read, so not all was checked"
    );
}

#[test]
fn opening_a_range_reads_it_once() {
    const VALUE: usize = 8 * 1024;
    for v2 in [false, true] {
        // The default segment holds 8 GiB, so in most ranges nearly all the
        // records are in the open segment.
        for (shape, per_segment, sealed) in
            [("sealed segments", 8, 7), ("one open segment", 1_000, 0)]
        {
            let what = format!("{shape}, v2={v2}");
            let sim = range(v2, 60, per_segment, VALUE);
            let (env, read) = watched(&sim, usize::MAX, None);
            let mut set = open(&env).unwrap();
            assert_read_once(read.load(Ordering::SeqCst), size(&sim), &what);
            assert_eq!(set.sealed().len(), sealed, "{what}");
            assert_eq!(records(&mut set).len(), 60, "{what}");
        }
    }
}

/// Adoption reads the last segment a second time, for the producer state that
/// the new one begins with.
#[test]
fn adopting_a_sealed_prefix_reads_it_once_and_its_last_segment_again() {
    for v2 in [false, true] {
        let sim = range(v2, 24, 8, 32 * 1024);
        let env = sim.env(SEED);
        let tail = files(&sim)
            .into_keys()
            .find(|path| path.extension().is_some_and(|kind| kind == "active"))
            .unwrap();
        let sealed = ActiveSegment::recover_in(&env, &tail)
            .unwrap()
            .seal()
            .unwrap();
        let last = sealed.content_bytes();
        drop(sealed);
        let before = size(&sim);
        let (env, read) = watched(&sim, usize::MAX, None);
        let mut set = SegmentSet::adopt_in(&env, ROOT, Uuid::from_u128(9)).unwrap();
        let read = read.load(Ordering::SeqCst);
        assert_read_once(read - last, before, &format!("v2={v2}"));
        assert_eq!(records(&mut set).len(), 24);
    }
}

/// Recovery cuts the open segment at the commit boundary that discovery read.
/// A writer that is not gone yet can have moved it since, for a record that is
/// new or for one that was already in the file.
#[test]
fn a_record_committed_while_the_range_opens_is_kept() {
    for v2 in [false, true] {
        for already_written in [false, true] {
            let what = format!("v2={v2}, already written: {already_written}");
            let sim = range(v2, 5, 2, 16);
            let mut other = open(&sim.env(SEED)).unwrap();
            let write = |set: &mut SegmentSet| {
                set.append_group_minting(&[record(5, 16)], Durability::Buffered)
                    .unwrap();
            };
            if already_written {
                write(&mut other);
            }
            let hook: Hook = Box::new(move || {
                if !already_written {
                    write(&mut other);
                }
                other.commit().unwrap();
            });
            let (env, _) = watched(&sim, usize::MAX, Some(hook));
            let mut set = open(&env).unwrap();
            assert_eq!(set.next_offset(), 6, "{what}");
            assert_eq!(records(&mut set).len(), 6, "{what}");
            drop(set);
            assert_eq!(open(&sim.env(SEED)).unwrap().next_offset(), 6, "{what}");
        }
    }
}

/// The same for a record that such a writer has written and not committed. It
/// was not there when discovery measured the file. It has to be cut off all the
/// same, or it would stay behind the end that the next record is written at.
#[test]
fn a_record_written_while_the_range_opens_is_cut_off_if_it_is_not_committed() {
    for v2 in [false, true] {
        let sim = range(v2, 5, 2, 16);
        let before = files(&sim);
        let mut other = open(&sim.env(SEED)).unwrap();
        let hook: Hook = Box::new(move || {
            other
                .append_group_minting(&[record(5, 16)], Durability::Buffered)
                .unwrap();
        });
        let (env, _) = watched(&sim, usize::MAX, Some(hook));
        let mut set = open(&env).unwrap();
        assert_eq!(records(&mut set).len(), 5, "v2={v2}");
        assert_eq!(files(&sim), before, "v2={v2}: the record was not cut off");
    }
}

/// A range with a segment missing in the middle is refused, and a sidecar that
/// would be written again in a whole range is left as it is.
#[test]
fn a_range_with_a_gap_is_refused_and_not_changed() {
    for v2 in [false, true] {
        for adopt in [false, true] {
            let sim = range(v2, 7, 2, 16);
            let mut disk = sim.snapshot();
            disk.files.retain(|path, _| {
                let name = path.file_name().unwrap().to_string_lossy();
                let doomed = |base: u64| name.starts_with(&format!("range-{base:020}."));
                !(doomed(2) || (adopt && doomed(6)))
            });
            let index = disk
                .files
                .keys()
                .find(|path| path.extension().is_some_and(|kind| kind == "index"))
                .unwrap()
                .clone();
            sim.restore(&disk);
            sim.corrupt(&index, 0, 0x01);
            let before = files(&sim);
            let refused = if adopt {
                SegmentSet::adopt_in(&sim.env(SEED), ROOT, Uuid::from_u128(9)).err()
            } else {
                SegmentSet::open_in(&sim.env(SEED), ROOT).err()
            };
            let what = format!("v2={v2}, adopt={adopt}");
            let reason = refused.expect(&what).to_string();
            assert!(
                reason.contains("previous one ended at 2") || reason.contains("not contiguous"),
                "{what}: {reason}"
            );
            assert_eq!(files(&sim), before, "{what}: refused, and changed");
        }
    }
}

/// The range is whole, and nothing is to be rebuilt or restored: the process
/// may open too few files for it.
#[test]
fn too_few_open_files_is_reported_as_that_and_not_as_damage() {
    let sim = range(true, 21, 2, 16);
    let before = files(&sim);
    for most_open in 1..=10 {
        let (env, _) = watched(&sim, most_open, None);
        match open(&env) {
            Err(LogError::Io { source, .. }) if source.raw_os_error() == Some(EMFILE) => {}
            Err(error) => panic!("{most_open} open files: {error}"),
            Ok(_) => panic!("{most_open} open files are enough for 11 segments"),
        }
        assert_eq!(files(&sim), before, "{most_open} open files");
    }
    let (env, _) = watched(&sim, 13, None);
    assert_eq!(records(&mut open(&env).unwrap()).len(), 21);
}

/// The disk after a crash in a roll that left the newest segment sealed, with
/// nothing after it.
fn interrupted_roll() -> SimDiskState {
    let sim = range(true, 4, 2, 16);
    let whole = sim.snapshot();
    for op in 0.. {
        sim.restore(&whole);
        let mut set = open(&sim.env(SEED)).unwrap();
        sim.set_fault(FaultPlan::CrashBefore(sim.op_count() + op));
        let appended = set.append_group_minting(&[record(4, 16)], Durability::Fsync);
        drop(set);
        assert!(appended.is_err(), "no crash left such a disk");
        sim.reboot();
        let disk = sim.snapshot();
        sim.restore(&disk);
        if let Err(LogError::TailSealedWithoutSuccessor { .. }) = open(&sim.env(SEED)) {
            return disk;
        }
    }
    unreachable!()
}

/// The same for the two that look at a range without a tail before they give
/// it one. A segment taken for a damaged one would mean that the marker is of
/// another roll, and the operator would be told to rebuild the replica.
#[test]
fn too_few_open_files_do_not_unprove_an_interrupted_roll() {
    let disk = interrupted_roll();
    let sim = SimStorage::new();
    let (mut refused, mut finished) = (0, 0);
    for most_open in 1..=8 {
        for reconfigure in [false, true] {
            sim.restore(&disk);
            let (env, _) = watched(&sim, most_open, None);
            let what = format!("{most_open} open files, reconfigure: {reconfigure}");
            let result = if reconfigure {
                let thresholds = RollThresholds::default();
                SegmentSet::adopt_for_reconfigure(&env, ROOT, thresholds, Uuid::from_u128(9))
            } else {
                SegmentSet::finish_interrupted_roll_in(&env, ROOT)
                    .map(|proven| proven.unwrap_or_else(|why| panic!("{what}: {why:?}")))
            };
            match result {
                Err(LogError::Io { source, .. }) if source.raw_os_error() == Some(EMFILE) => {
                    refused += 1;
                }
                Err(error) => panic!("{what}: {error}"),
                Ok(set) => {
                    assert_eq!(set.next_offset(), 4, "{what}");
                    finished += 1;
                }
            }
        }
    }
    assert!(refused > 0 && finished > 0, "{refused} {finished}");
}

/// One byte changed anywhere in the range: it is refused and left as it is, or
/// it serves every record and what was wrong is written again. The one read
/// finds what two reads found: this test passes with both.
#[test]
fn every_damaged_byte_is_refused_or_repaired() {
    for v2 in [false, true] {
        let sim = range(v2, 5, 2, 4);
        let whole = files(&sim);
        let expected = records(&mut open(&sim.env(SEED)).unwrap());
        assert_eq!(files(&sim), whole, "a healthy range opens without a write");
        let disk = sim.snapshot();
        let (mut refused, mut repaired) = (0, 0);
        for (path, bytes) in &whole {
            let kind = path.extension().and_then(|kind| kind.to_str()).unwrap();
            // Not here: the commit boundary of a segment that was sealed since,
            // which is not read any more, and the producer snapshots, which
            // are checked for sense but have no checksum.
            let sealed = whole.contains_key(&path.with_extension("segment"));
            if kind == "producers" || (sealed && kind == "commit") {
                continue;
            }
            let rebuildable = kind == "index" || kind == "chunks";
            // Who sealed a v2 segment is only stated. Its records do not show
            // it, so a manifest that names another node is taken at its word.
            let text = String::from_utf8_lossy(bytes);
            let stated = match (text.find("\"sealing_node_id\""), text.find("\"evidence\"")) {
                (Some(from), Some(to)) => from..to,
                _ => 0..0,
            };
            for at in (0..bytes.len()).filter(|at| !stated.contains(at)) {
                sim.restore(&disk);
                sim.corrupt(path, at, 0x01);
                let damaged = files(&sim);
                let what = format!("v2={v2} byte {at} of {}", path.display());
                match open(&sim.env(SEED)) {
                    Err(_) => {
                        assert!(
                            !rebuildable,
                            "{what}: refused for a file that can be rebuilt"
                        );
                        assert_eq!(files(&sim), damaged, "{what}: refused, and changed");
                        refused += 1;
                    }
                    Ok(mut set) => {
                        assert!(rebuildable, "{what}: the damage was not found");
                        assert_eq!(records(&mut set), expected, "{what}");
                        assert_eq!(files(&sim), whole, "{what}: the file was not rebuilt");
                        repaired += 1;
                    }
                }
            }
        }
        assert!(
            refused > 0 && repaired > 0,
            "v2={v2}: {refused}, {repaired}"
        );
    }
}
