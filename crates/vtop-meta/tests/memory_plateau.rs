//! A metadata node that only renews leases stops growing (#727).
//!
//! `memory_bounds.rs` pins what one command reads and what the state holds.
//! This one asks the allocator: once the table of recent request ids is full,
//! 50,000 more commands must leave the live heap where it was, whatever holds
//! it; and reading the log must not leave free memory behind in the
//! allocator, which counts as the process's own all the same.
//!
//! It drives the store, not a node: no Raft, no sockets, no audit delivery.
//! The same question about whole processes is live-chaos scenario 36.
//!
//! glibc only: the second half reads its allocator's own accounts.
#![cfg(all(target_os = "linux", target_env = "gnu"))]

use std::alloc::{GlobalAlloc, Layout, System};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use uuid::Uuid;
use vtop_log::env::{DirEntryInfo, Env, OpenMode, Storage, StorageFile};
use vtop_meta::{
    CommandEnvelope, MetaLogConfig, MetaLogEntry, MetaLogPayload, MetaStorage, MetaStorageConfig,
    MetadataCommand, DEDUP_CAPACITY,
};

/// The system allocator, counting the bytes in use.
struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every call goes to `System` unchanged; the counter is beside it.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        LIVE.fetch_add(layout.size(), Ordering::Relaxed);
        System.alloc(layout)
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        System.dealloc(pointer, layout)
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

fn live() -> usize {
    LIVE.load(Ordering::Relaxed)
}

/// Bytes the allocator holds free, over all its arenas.
fn held_free() -> usize {
    // SAFETY: reads the allocator's own counters; takes no argument.
    unsafe { libc::mallinfo2() }.fordblks
}

/// The counters are the process's, so the tests here take turns.
fn alone() -> MutexGuard<'static, ()> {
    static TURN: Mutex<()> = Mutex::new(());
    TURN.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The real filesystem without its syncs: a simulated disk would hold the
/// files on the heap being measured, and nothing here is about a crash.
struct Unsynced(Arc<dyn Storage>);

struct UnsyncedFile(Box<dyn StorageFile>);

impl Read for UnsyncedFile {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        self.0.read(buffer)
    }
}

impl Write for UnsyncedFile {
    fn write(&mut self, buffer: &[u8]) -> std::io::Result<usize> {
        self.0.write(buffer)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.0.flush()
    }
}

impl Seek for UnsyncedFile {
    fn seek(&mut self, position: SeekFrom) -> std::io::Result<u64> {
        self.0.seek(position)
    }
}

impl StorageFile for UnsyncedFile {
    fn sync_data(&mut self) -> std::io::Result<()> {
        Ok(())
    }
    fn set_len(&mut self, len: u64) -> std::io::Result<()> {
        self.0.set_len(len)
    }
    fn len(&self) -> std::io::Result<u64> {
        self.0.len()
    }
}

impl Storage for Unsynced {
    fn open(&self, path: &Path, mode: OpenMode) -> std::io::Result<Box<dyn StorageFile>> {
        Ok(Box::new(UnsyncedFile(self.0.open(path, mode)?)))
    }
    fn read(&self, path: &Path) -> std::io::Result<Vec<u8>> {
        self.0.read(path)
    }
    fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        self.0.rename(from, to)
    }
    fn remove_file(&self, path: &Path) -> std::io::Result<()> {
        self.0.remove_file(path)
    }
    fn exists(&self, path: &Path) -> std::io::Result<bool> {
        self.0.exists(path)
    }
    fn read_dir(&self, path: &Path) -> std::io::Result<Vec<DirEntryInfo>> {
        self.0.read_dir(path)
    }
    fn sync_dir(&self, _path: &Path) -> std::io::Result<()> {
        Ok(())
    }
}

const NODE: Uuid = Uuid::from_u128(0x10);
const TOPIC: Uuid = Uuid::from_u128(0x20);
const RANGE: Uuid = Uuid::from_u128(0x21);
const LEASE_MS: u64 = 6_000;

/// A node, a topic and a lease, then that lease renewed for ever.
fn entry(index: u64) -> MetaLogEntry {
    let env = CommandEnvelope {
        // Spread over the id's bytes, as a random one is.
        request_id: Uuid::from_u128(u128::from(index).wrapping_mul(0x9E37_79B9_7F4A_7C15_F39C)),
        issued_at_ms: 1_750_000_000_000 + index as i64,
    };
    let command = match index {
        1 => MetadataCommand::RegisterNode {
            env,
            node_uuid: NODE,
            addr: "10.0.0.1:9200".to_owned(),
            expected_generation: None,
        },
        2 => MetadataCommand::CreateTopic {
            env,
            name: "events.v1".to_owned(),
            topic_uuid: TOPIC,
            root_range_uuid: RANGE,
        },
        3 => MetadataCommand::AcquireRangeLease {
            env,
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            holder_node_uuid: NODE,
            expected_range_generation: 0,
            lease_duration_ms: LEASE_MS,
        },
        _ => MetadataCommand::RenewRangeLease {
            env,
            topic_uuid: TOPIC,
            range_uuid: RANGE,
            holder_node_uuid: NODE,
            expected_fencing_epoch: 1,
            lease_duration_ms: LEASE_MS,
        },
    };
    MetaLogEntry {
        term: 1,
        index,
        payload: MetaLogPayload::Normal(command),
    }
}

fn open(directory: &Path, log: MetaLogConfig) -> MetaStorage {
    let mut env = Env::real();
    env.storage = Arc::new(Unsynced(Arc::clone(&env.storage)));
    MetaStorage::open_with(
        &env,
        directory,
        Uuid::from_u128(0xc1),
        MetaStorageConfig { log },
    )
    .unwrap()
}

/// Every command appended, read back once as a follower's replication does,
/// and applied; a snapshot and a purge every 5,000, as Raft asks for them.
#[test]
fn the_live_heap_stands_still_once_the_request_table_is_full() {
    const COMMANDS: u64 = 150_000;
    const SETTLED: u64 = 100_000;
    const SNAPSHOT_EVERY: u64 = 5_000;
    const MOST_CHANGE: usize = 256 * 1024;
    assert!(SETTLED > DEDUP_CAPACITY as u64);

    let _turn = alone();
    let directory = tempfile::tempdir().unwrap();
    // Small chunks: the index of a chunk's entries is held until the chunk
    // is purged, and with the default 8 MiB that rises and falls by more than
    // this looks for. Every chunk but the newest is purged at each snapshot.
    let mut storage = open(
        directory.path(),
        MetaLogConfig {
            max_chunk_bytes: 128 * 1024,
        },
    );
    let mut series = Vec::with_capacity(64);
    for index in 1..=COMMANDS {
        storage.append(&[entry(index)]).unwrap();
        storage.log().read_range(index, index + 1).unwrap();
        storage.apply_through(index).unwrap();
        if index % SNAPSHOT_EVERY == 0 {
            storage.write_snapshot().unwrap();
            storage.purge_upto(index).unwrap();
            series.push((index, live()));
        }
    }
    let at = |wanted: u64| {
        series
            .iter()
            .find(|(index, _)| *index == wanted)
            .map(|(_, live)| *live)
            .unwrap()
    };
    let (settled, end) = (at(SETTLED), at(COMMANDS));
    eprintln!("live bytes by command: {series:?}");
    assert!(
        settled.abs_diff(end) < MOST_CHANGE,
        "between {SETTLED} and {COMMANDS} commands the live heap went from {settled} to {end} \
         bytes; by command: {series:?}"
    );
}

/// The log is read by whichever thread applies, replicates or delivers audit
/// records, and glibc gives threads arenas of their own, each of which keeps
/// what is freed into it. A read that allocates the whole chunk leaves a chunk
/// behind in every one of them.
#[test]
fn reading_the_log_from_many_threads_leaves_no_chunks_in_the_allocator() {
    const COMMANDS: u64 = 40_000;
    const THREADS: usize = 8;
    /// The chunk is about 6 MiB by then; one kept copy of it is over this.
    const MOST_KEPT: usize = 2 * 1024 * 1024;

    let _turn = alone();
    let directory = tempfile::tempdir().unwrap();
    let mut storage = open(directory.path(), MetaLogConfig::default());
    let mut next = 1;
    while next <= COMMANDS {
        let batch: Vec<MetaLogEntry> = (next..next + 1_000).map(entry).collect();
        next += 1_000;
        storage.append(&batch).unwrap();
        storage.apply_through(next - 1).unwrap();
    }
    let storage = Mutex::new(storage);
    let before = held_free();
    std::thread::scope(|scope| {
        for _ in 0..THREADS {
            scope.spawn(|| {
                for _ in 0..20 {
                    let read = storage
                        .lock()
                        .unwrap()
                        .log()
                        .read_range(COMMANDS, COMMANDS + 1);
                    assert_eq!(read.unwrap(), vec![entry(COMMANDS)]);
                    std::thread::yield_now();
                }
            });
        }
    });
    let after = held_free();
    eprintln!("free bytes the allocator holds: {before} before, {after} after");
    assert!(
        after.saturating_sub(before) < MOST_KEPT,
        "{THREADS} threads reading one entry each left {} more free bytes in the allocator \
         ({before} before, {after} after)",
        after - before
    );
}
