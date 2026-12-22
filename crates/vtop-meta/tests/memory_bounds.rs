//! What a metadata node holds in memory for a cluster that is only renewing
//! its leases (#727).
//!
//! Two things here follow the number of commands: how much of the log is read
//! back to apply one, and the state the commands leave behind. Both must stay
//! where they are however many commands there have been. Nothing here measures
//! the process's resident memory. The reads are also checked for what they
//! return, since they no longer hold the whole chunk.

use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use uuid::Uuid;
use vtop_log::env::{DirEntryInfo, Env, OpenMode, Storage, StorageFile};
use vtop_log::sim::SimStorage;
use vtop_meta::{
    CommandEnvelope, MetaLog, MetaLogConfig, MetaLogEntry, MetaLogPayload, MetaStateMachine,
    MetaStorage, MetaStoreError, MetadataCommand, MetadataResponse, DEDUP_CAPACITY,
};

const NODE: Uuid = Uuid::from_u128(0x10);
const TOPIC: Uuid = Uuid::from_u128(0x20);
const RANGE: Uuid = Uuid::from_u128(0x21);
/// The soak's lease, in milliseconds.
const LEASE_MS: u64 = 6_000;
const START_MS: i64 = 1_750_000_000_000;

fn envelope(index: u64) -> CommandEnvelope {
    CommandEnvelope {
        request_id: Uuid::from_u128(0xF00D_0000 + u128::from(index)),
        issued_at_ms: START_MS + index as i64,
    }
}

/// Commands 1..=3: a node, a topic, and the lease every later one renews.
fn setup() -> Vec<MetadataCommand> {
    vec![
        MetadataCommand::RegisterNode {
            env: envelope(1),
            node_uuid: NODE,
            addr: "10.0.0.1:9200".to_owned(),
            expected_generation: None,
        },
        MetadataCommand::CreateTopic {
            env: envelope(2),
            name: "events.v1".to_owned(),
            topic_uuid: TOPIC,
            root_range_uuid: RANGE,
        },
        MetadataCommand::AcquireRangeLease {
            env: envelope(3),
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            holder_node_uuid: NODE,
            expected_range_generation: 0,
            lease_duration_ms: LEASE_MS,
        },
    ]
}

fn renewal(index: u64) -> MetadataCommand {
    MetadataCommand::RenewRangeLease {
        env: envelope(index),
        topic_uuid: TOPIC,
        range_uuid: RANGE,
        holder_node_uuid: NODE,
        expected_fencing_epoch: 1,
        lease_duration_ms: LEASE_MS,
    }
}

fn entry(index: u64, command: MetadataCommand) -> MetaLogEntry {
    MetaLogEntry {
        term: 1,
        index,
        payload: MetaLogPayload::Normal(command),
    }
}

/// Storage that counts the bytes read through it.
struct CountsReads {
    inner: Arc<dyn Storage>,
    bytes: Arc<AtomicU64>,
}

struct CountedFile {
    inner: Box<dyn StorageFile>,
    bytes: Arc<AtomicU64>,
}

impl Read for CountedFile {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let read = self.inner.read(buffer)?;
        self.bytes.fetch_add(read as u64, Ordering::SeqCst);
        Ok(read)
    }
}

impl Write for CountedFile {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        self.inner.write(buffer)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.inner.flush()
    }
}

impl Seek for CountedFile {
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
        self.inner.seek(position)
    }
}

impl StorageFile for CountedFile {
    fn sync_data(&mut self) -> std::io::Result<()> {
        self.inner.sync_data()
    }
    fn set_len(&mut self, len: u64) -> std::io::Result<()> {
        self.inner.set_len(len)
    }
    fn len(&self) -> std::io::Result<u64> {
        self.inner.len()
    }
}

impl Storage for CountsReads {
    fn open(&self, path: &Path, mode: OpenMode) -> std::io::Result<Box<dyn StorageFile>> {
        Ok(Box::new(CountedFile {
            inner: self.inner.open(path, mode)?,
            bytes: Arc::clone(&self.bytes),
        }))
    }
    fn read(&self, path: &Path) -> std::io::Result<Vec<u8>> {
        let bytes = self.inner.read(path)?;
        self.bytes.fetch_add(bytes.len() as u64, Ordering::SeqCst);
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

/// An empty simulated disk, and the bytes read from it.
fn counted_disk() -> (Env, Arc<AtomicU64>) {
    let sim = SimStorage::new();
    sim.create_dir_all(Path::new("/meta"));
    let mut env: Env = sim.env(0x727);
    let bytes = Arc::new(AtomicU64::new(0));
    env.storage = Arc::new(CountsReads {
        inner: Arc::clone(&env.storage),
        bytes: Arc::clone(&bytes),
    });
    (env, bytes)
}

/// A lease renewal is about 150 bytes, and every voter reads it back twice to
/// apply it (openraft's read, then `apply_through`'s), the leader once more
/// for each follower. What those reads cost must not depend on how long the
/// log's newest chunk has become: it grows to 8 MiB, and every read of it
/// allocated a buffer of that size.
#[test]
fn applying_a_renewal_reads_that_renewal_not_the_whole_log_chunk() {
    const RENEWALS: u64 = 20_000;
    /// Generous for one frame, and far below the 3 MiB the chunk reaches.
    const MOST_BYTES_PER_READ: u64 = 4_096;

    let (env, bytes) = counted_disk();
    let mut storage = MetaStorage::open_in(&env, "/meta", Uuid::from_u128(0xc1)).unwrap();

    let first: Vec<MetaLogEntry> = setup()
        .into_iter()
        .zip(1..)
        .map(|(command, index)| entry(index, command))
        .collect();
    storage.append(&first).unwrap();
    storage.apply_through(3).unwrap();

    let mut next = 4;
    let one_renewal = |storage: &mut MetaStorage, index: u64| {
        storage.append(&[entry(index, renewal(index))]).unwrap();
        bytes.store(0, Ordering::SeqCst);
        let read = storage.log().read_range(index, index + 1).unwrap();
        let replicate = bytes.swap(0, Ordering::SeqCst);
        assert_eq!(read, vec![entry(index, renewal(index))]);
        let answers = storage.apply_through(index).unwrap();
        assert!(
            matches!(answers[..], [MetadataResponse::LeaseGranted { .. }]),
            "{answers:?}"
        );
        (replicate, bytes.swap(0, Ordering::SeqCst))
    };
    let early = one_renewal(&mut storage, next);
    next += 1;

    while next < RENEWALS {
        let batch: Vec<MetaLogEntry> = (next..next + 1_000)
            .map(|index| entry(index, renewal(index)))
            .collect();
        next += 1_000;
        storage.append(&batch).unwrap();
        storage.apply_through(next - 1).unwrap();
    }
    let late = one_renewal(&mut storage, next);

    assert!(
        late.0 <= MOST_BYTES_PER_READ && late.1 <= MOST_BYTES_PER_READ,
        "after {next} commands, reading one renewal back to replicate it took {} bytes and \
         applying it {} bytes (it was {} and {} at the start); it must not grow with the log",
        late.0,
        late.1,
        early.0,
        early.1
    );
}

/// Entries whose frames differ in length, so that a span computed from the
/// wrong entry cannot come out right.
fn uneven(term: u64, indices: std::ops::RangeInclusive<u64>) -> Vec<MetaLogEntry> {
    indices
        .map(|index| MetaLogEntry {
            term,
            index,
            payload: MetaLogPayload::Normal(MetadataCommand::RegisterNode {
                env: envelope(index),
                node_uuid: NODE,
                addr: "a".repeat(1 + (index * 7 % 30) as usize),
                expected_generation: None,
            }),
        })
        .collect()
}

fn frame_bytes(entries: &[MetaLogEntry]) -> u64 {
    entries
        .iter()
        .map(|entry| entry.encode_frame().unwrap().len() as u64)
        .sum()
}

/// Every range of `log` holds what was appended, and reading it reads those
/// entries' frames and not a byte more.
fn assert_every_read(log: &MetaLog, held: &[MetaLogEntry], bytes: &AtomicU64, when: &str) {
    assert_eq!(log.entry_count(), held.len(), "{when}");
    for from in 0..held.len() {
        for to in from + 1..=held.len() {
            let wanted = &held[from..to];
            let (start, end) = (wanted[0].index, wanted[to - from - 1].index + 1);
            bytes.store(0, Ordering::SeqCst);
            let read = log.read_range(start, end).unwrap();
            let cost = bytes.load(Ordering::SeqCst);
            assert_eq!(read, wanted, "{when}: [{start}, {end})");
            assert_eq!(
                cost,
                frame_bytes(wanted),
                "{when}: bytes read for [{start}, {end})"
            );
        }
    }
}

/// The span read for a range may start and end anywhere in a chunk, and cover
/// several chunks. Checked for every range, with the log cut at every entry in
/// turn, then extended, purged and reopened.
#[test]
fn every_read_returns_the_entries_asked_for_and_reads_only_their_frames() {
    const ENTRIES: u64 = 20;
    let first = uneven(1, 1..=ENTRIES);
    let longest = first
        .iter()
        .map(|entry| frame_bytes(std::slice::from_ref(entry)))
        .max()
        .unwrap();
    // At least four entries to a chunk, beside its 68-byte header.
    let config = MetaLogConfig {
        max_chunk_bytes: 4 * longest + 68,
    };
    let cluster = Uuid::from_u128(0xc1);
    for cut in 2..=ENTRIES {
        let (env, bytes) = counted_disk();
        let mut log = MetaLog::open_in(&env, "/meta", cluster, config).unwrap();
        log.append(&first).unwrap();
        assert!(
            (3..=ENTRIES as usize / 4).contains(&log.chunk_count()),
            "{} chunks: the ranges below must cross chunks, and end inside them",
            log.chunk_count()
        );
        assert_every_read(&log, &first, &bytes, "appended");

        log.truncate_since(cut).unwrap();
        let mut held = first[..cut as usize - 1].to_vec();
        assert_every_read(&log, &held, &bytes, &format!("cut at {cut}"));

        let later = uneven(2, cut..=ENTRIES + 4);
        log.append(&later).unwrap();
        held.extend(later);
        assert_every_read(&log, &held, &bytes, &format!("cut at {cut}, extended"));

        log.purge_upto(ENTRIES / 2).unwrap();
        let kept_from = log.first_index().unwrap();
        assert!(kept_from > 1, "cut at {cut}: nothing was purged");
        held.retain(|entry| entry.index >= kept_from);
        assert_every_read(&log, &held, &bytes, &format!("cut at {cut}, purged"));

        drop(log);
        let log = MetaLog::open_in(&env, "/meta", cluster, config).unwrap();
        assert_every_read(&log, &held, &bytes, &format!("cut at {cut}, reopened"));
    }
}

/// A chunk that lost its end under an open log is corrupt, not an I/O error to
/// retry and not a shorter answer, and the message names the first entry that
/// is gone.
#[test]
fn a_chunk_cut_short_under_the_log_is_corruption_at_the_first_lost_entry() {
    const ENTRIES: u64 = 6;
    let entries = uneven(1, 1..=ENTRIES);
    let last_frame = frame_bytes(&entries[ENTRIES as usize - 1..]);
    for (lost_bytes, first_lost) in [
        (1, ENTRIES),                  // inside the last frame
        (last_frame, ENTRIES),         // exactly at its start
        (last_frame + 1, ENTRIES - 1), // before its start
    ] {
        let (env, _) = counted_disk();
        let mut log = MetaLog::open_in(
            &env,
            "/meta",
            Uuid::from_u128(0xc1),
            MetaLogConfig::default(),
        )
        .unwrap();
        log.append(&entries).unwrap();
        let chunk = env.storage.read_dir(Path::new("/meta")).unwrap();
        assert_eq!(chunk.len(), 1, "one chunk holds them all");
        let mut file = env
            .storage
            .open(&chunk[0].path, OpenMode::ReadWrite)
            .unwrap();
        let left = file.len().unwrap() - lost_bytes;
        file.set_len(left).unwrap();
        drop(file);

        let refused = |start: u64, named: u64| match log.read_range(start, ENTRIES + 1) {
            Err(MetaStoreError::Corrupt { reason, .. }) => assert!(
                reason.starts_with(&format!("entry {named} at byte "))
                    && reason.contains(&format!("ends at byte {left},")),
                "{lost_bytes} bytes lost, read from {start}: {reason}"
            ),
            other => panic!("{lost_bytes} bytes lost, read from {start}: {other:?}"),
        };
        refused(1, first_lost);
        // Alone, the last entry is the first one lost, even if the file now
        // ends before it starts.
        refused(ENTRIES, ENTRIES);
        assert_eq!(
            log.read_range(1, first_lost).unwrap(),
            entries[..first_lost as usize - 1],
            "the entries before the cut are whole"
        );
    }
}

/// The other half: the state renewals leave behind. They mint no epoch and
/// record no transition, and the request ids they are deduplicated by are a
/// bounded table, so past its capacity neither the records nor a snapshot
/// grow.
#[test]
fn renewals_leave_the_state_and_its_snapshot_bounded() {
    let mut state = MetaStateMachine::new();
    for (command, index) in setup().iter().zip(1..) {
        state.apply(index, command);
    }
    let records = state.record_count();
    let capacity = DEDUP_CAPACITY as u64;
    let renew_through = |state: &mut MetaStateMachine, from: u64, to: u64| {
        for index in from..to {
            let answer = state.apply(index, &renewal(index));
            assert!(
                matches!(answer, MetadataResponse::LeaseGranted { .. }),
                "renewal {index}: {answer:?}"
            );
        }
        state.encode_snapshot().unwrap().len()
    };
    let full = renew_through(&mut state, 4, capacity + 4);
    let twice = renew_through(&mut state, capacity + 4, 2 * capacity + 4);
    assert_eq!(state.record_count(), records, "a renewal added a record");
    assert_eq!(state.dedup_len(), DEDUP_CAPACITY);
    // The first commands' answers are larger than a renewal's, and have been
    // evicted by the end; nothing else may differ.
    assert!(
        twice <= full + 1_024,
        "the snapshot grew from {full} to {twice} bytes over {capacity} more renewals"
    );
}
