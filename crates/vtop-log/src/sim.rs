//! Deterministic in-memory storage simulator for crash and fault sweeps.
//!
//! The simulator distinguishes durable state from volatile state the way a
//! POSIX filesystem does: file data becomes durable on `sync_data`, directory
//! entries (creates, renames, removals) become durable on `sync_dir`. A
//! simulated crash discards volatile state. [`FaultPlan::CrashDuringWrite`]
//! instead keeps the volatile op log as an in-order prefix whose final write
//! may be torn at any byte. [`FaultPlan::CrashKeeping`] keeps any part of it,
//! in any combination, as a file system may that writes back in its own order.

use crate::env::{Clock, DirEntryInfo, Env, OpenMode, Rng, Storage, StorageFile};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};

/// One deterministic fault, keyed by the global operation counter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FaultPlan {
    None,
    /// Crash before operation `op` executes; nothing volatile survives.
    CrashBefore(u64),
    /// Crash during write operation `op`: every earlier volatile op reaches
    /// disk in order and the write itself is truncated at `byte_cut`.
    CrashDuringWrite {
        op: u64,
        byte_cut: usize,
    },
    /// Crash before operation `op` on a file system that had written back any
    /// part of what nobody had synced yet, also a newer change without an older
    /// one. `kept` is a number in base 3 with one digit for each unsynced
    /// change, the oldest one lowest: 0 is lost, 1 is a write of which only the
    /// first half arrived, and 2 reached the disk. Where two that are kept touch
    /// the same bytes, the newer one wins: the file system writes back what the
    /// file holds, and never an older state over a newer one. No more than 40
    /// changes may be unsynced. See [`SimStorage::unsynced_at_crash`].
    CrashKeeping {
        op: u64,
        kept: u64,
    },
    /// Operation `op` fails with `kind` without crashing.
    FailOp {
        op: u64,
        kind: io::ErrorKind,
    },
    /// Operation `op` and EVERY operation after it fail with `kind`, without
    /// crashing: a disk that goes bad and stays bad.
    ///
    /// [`FaultPlan::FailOp`] can only ever test a failure that something else
    /// gets to clean up after, because the cleanup itself always succeeds.
    /// That makes the interesting question — what a caller is told when the
    /// recovery path ALSO fails — unreachable, and error paths that are never
    /// exercised are the ones that lie.
    FailOpsFrom {
        op: u64,
        kind: io::ErrorKind,
    },
}

// NOTE FOR THE NEXT VARIANT ADDED HERE: the fault dispatch lives in TWO places.
// `SimState::begin_op` covers opens, reads, renames, unlinks, fsyncs and the
// rest; `SimFile::write` carries its own copy, because a torn write needs the
// buffer and the handle's position, which `begin_op` does not have. A variant
// handled in only one of them applies to only some operations — and a fault
// that does not fully apply makes every test built on it pass for the wrong
// reason. `FailOpsFrom` shipped that way for exactly one review round.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TraceKind {
    Open,
    HandleRead,
    HandleWrite,
    HandleSeek,
    HandleSetLen,
    HandleSyncData,
    HandleLen,
    ReadFile,
    Rename,
    RemoveFile,
    Exists,
    ReadDir,
    SyncDir,
}

/// One executed storage operation, in global order. `len` is the payload
/// length for writes and zero otherwise.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceEntry {
    pub index: u64,
    pub kind: TraceKind,
    pub path: PathBuf,
    pub len: u64,
}

/// A snapshot of durable disk contents.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SimDiskState {
    pub files: BTreeMap<PathBuf, Vec<u8>>,
    pub dirs: BTreeSet<PathBuf>,
}

/// Most files a bundle restores; more is not a deeper input, only a slower one.
const MAX_BUNDLE_FILES: usize = 64;

impl SimDiskState {
    /// The disk as one flat byte string, the form the fuzz targets that read
    /// several files at once take their input in (#729): for each file, a
    /// big-endian `u16` path length, the UTF-8 absolute path, a big-endian
    /// `u32` content length, the content. Directories are not stored; they
    /// are every file's ancestors.
    pub fn to_bundle(&self) -> Vec<u8> {
        let mut out = Vec::new();
        for (path, bytes) in &self.files {
            let path = path.to_string_lossy();
            out.extend_from_slice(&(path.len() as u16).to_be_bytes());
            out.extend_from_slice(path.as_bytes());
            out.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
            out.extend_from_slice(bytes);
        }
        out
    }

    /// Read a bundle back. It is fuzzer input, so this never fails and never
    /// panics: it stops at the first entry that runs past the end, skips a
    /// path that is not absolute UTF-8 without a NUL, and keeps at most
    /// [`MAX_BUNDLE_FILES`] files.
    pub fn from_bundle(mut bytes: &[u8]) -> Self {
        let mut disk = Self::default();
        while disk.files.len() < MAX_BUNDLE_FILES {
            let Some((path, rest)) = take_prefixed(bytes, 2) else {
                break;
            };
            let Some((content, rest)) = take_prefixed(rest, 4) else {
                break;
            };
            bytes = rest;
            let Ok(path) = std::str::from_utf8(path) else {
                continue;
            };
            if !path.starts_with('/') || path.contains('\0') {
                continue;
            }
            let path = PathBuf::from(path);
            let mut ancestor = path.parent();
            while let Some(dir) = ancestor {
                disk.dirs.insert(dir.to_path_buf());
                ancestor = dir.parent();
            }
            disk.files.insert(path, content.to_vec());
        }
        disk
    }
}

/// A big-endian length of `width` bytes, then that many bytes.
fn take_prefixed(bytes: &[u8], width: usize) -> Option<(&[u8], &[u8])> {
    if bytes.len() < width {
        return None;
    }
    let (len, rest) = bytes.split_at(width);
    let len = len
        .iter()
        .fold(0_usize, |acc, byte| (acc << 8) | usize::from(*byte));
    (rest.len() >= len).then(|| rest.split_at(len))
}

#[derive(Clone, Debug)]
enum DataOp {
    Write { position: u64, bytes: Vec<u8> },
    SetLen { len: u64 },
}

#[derive(Clone, Debug)]
enum NsOp {
    Create { path: PathBuf, inode: usize },
    Rename { from: PathBuf, to: PathBuf },
    Remove { path: PathBuf },
}

#[derive(Clone, Debug)]
enum PendingOp {
    Data { inode: usize, op: DataOp },
    Namespace(NsOp),
}

#[derive(Clone, Debug, Default)]
struct Inode {
    durable: Vec<u8>,
    visible: Vec<u8>,
}

struct SimState {
    inodes: Vec<Inode>,
    ns_visible: BTreeMap<PathBuf, usize>,
    ns_durable: BTreeMap<PathBuf, usize>,
    /// Directories that exist. Modeled as pre-existing filesystem state (like
    /// a test's tempdir), durable immediately and outside the crash model.
    dirs: BTreeSet<PathBuf>,
    pending: Vec<PendingOp>,
    plan: FaultPlan,
    /// An operation that fails beside the plan: see [`SimStorage::fail_first`].
    fails_first: Option<(u64, io::ErrorKind)>,
    trace: Vec<TraceEntry>,
    next_op: u64,
    epoch: u64,
    crashed: bool,
    unsynced_at_crash: u32,
    failed_sync_loses_writes: bool,
}

impl SimState {
    fn new() -> Self {
        Self {
            inodes: Vec::new(),
            ns_visible: BTreeMap::new(),
            ns_durable: BTreeMap::new(),
            dirs: BTreeSet::new(),
            pending: Vec::new(),
            plan: FaultPlan::None,
            fails_first: None,
            trace: Vec::new(),
            next_op: 0,
            epoch: 0,
            crashed: false,
            unsynced_at_crash: 0,
            failed_sync_loses_writes: false,
        }
    }

    fn require_dir(&self, path: &Path) -> io::Result<()> {
        if self.dirs.contains(path) {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::NotFound,
                "no such simulated directory",
            ))
        }
    }

    fn check_fails_first(&self, index: u64) -> io::Result<()> {
        match self.fails_first {
            Some((op, kind)) if op == index => {
                Err(io::Error::new(kind, "injected storage failure"))
            }
            _ => Ok(()),
        }
    }

    /// Count the operation, record it, and apply any planned fault. `Err`
    /// means the operation must not take effect.
    fn begin_op(&mut self, kind: TraceKind, path: &Path, len: u64) -> io::Result<u64> {
        if self.crashed {
            return Err(io::Error::other("simulated storage is down until reboot"));
        }
        let index = self.next_op;
        self.next_op += 1;
        self.trace.push(TraceEntry {
            index,
            kind,
            path: path.to_path_buf(),
            len,
        });
        self.check_fails_first(index)?;
        match self.plan {
            FaultPlan::CrashBefore(op) if op == index => {
                self.materialize_crash(0, None);
                Err(io::Error::other("simulated crash before operation"))
            }
            // A torn crash aimed at a non-write op degenerates to CrashBefore;
            // write operations intercept this case in `write` instead.
            FaultPlan::CrashDuringWrite { op, .. }
                if op == index && kind != TraceKind::HandleWrite =>
            {
                self.materialize_crash(0, None);
                Err(io::Error::other("simulated crash before operation"))
            }
            FaultPlan::CrashKeeping { op, kept } if op == index => {
                self.crash_keeping(kept);
                Err(io::Error::other("simulated crash before operation"))
            }
            FaultPlan::FailOp { op, kind } if op == index => {
                Err(io::Error::new(kind, "injected storage failure"))
            }
            FaultPlan::FailOpsFrom { op, kind } if index >= op => {
                Err(io::Error::new(kind, "injected storage failure"))
            }
            _ => Ok(index),
        }
    }

    /// See [`FaultPlan::CrashKeeping`].
    fn crash_keeping(&mut self, kept: u64) {
        assert!(
            self.pending.len() <= 40,
            "{} unsynced changes, and a `u64` has 40 digits in base 3",
            self.pending.len()
        );
        self.unsynced_at_crash = self.pending.len() as u32;
        let mut digits = kept;
        self.pending.retain_mut(|change| {
            let digit = digits % 3;
            digits /= 3;
            if let (
                1,
                PendingOp::Data {
                    op: DataOp::Write { bytes, .. },
                    ..
                },
            ) = (digit, change)
            {
                bytes.truncate(bytes.len() / 2);
            }
            digit != 0
        });
        self.materialize_crash(self.pending.len(), None);
    }

    /// Apply the first `prefix` volatile ops in issue order, optionally
    /// followed by one torn write, then discard the rest of volatile state.
    fn materialize_crash(&mut self, prefix: usize, torn: Option<(usize, u64, Vec<u8>)>) {
        let pending = std::mem::take(&mut self.pending);
        for op in pending.into_iter().take(prefix) {
            match op {
                PendingOp::Data { inode, op } => {
                    apply_data_op(&mut self.inodes[inode].durable, &op)
                }
                PendingOp::Namespace(op) => apply_ns_op(&mut self.ns_durable, &op),
            }
        }
        if let Some((inode, position, bytes)) = torn {
            apply_data_op(
                &mut self.inodes[inode].durable,
                &DataOp::Write { position, bytes },
            );
        }
        self.ns_visible = self.ns_durable.clone();
        for inode in &mut self.inodes {
            inode.visible = inode.durable.clone();
        }
        self.plan = FaultPlan::None;
        self.crashed = true;
        self.epoch += 1;
    }

    fn visible_inode(&self, path: &Path) -> io::Result<usize> {
        self.ns_visible
            .get(path)
            .copied()
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "no such simulated file"))
    }

    fn promote_file(&mut self, inode: usize) {
        let retained = std::mem::take(&mut self.pending);
        for op in retained {
            match op {
                PendingOp::Data { inode: target, op } if target == inode => {
                    apply_data_op(&mut self.inodes[inode].durable, &op);
                }
                other => self.pending.push(other),
            }
        }
    }

    /// Forget the writes to `inode` that no fsync covered. A new length stays
    /// pending: it is metadata, not a page.
    fn lose_writes(&mut self, inode: usize) {
        self.pending.retain(|op| {
            !matches!(op, PendingOp::Data { inode: target, op: DataOp::Write { .. } } if *target == inode)
        });
    }

    fn promote_dir(&mut self, dir: &Path) {
        let retained = std::mem::take(&mut self.pending);
        for op in retained {
            match op {
                PendingOp::Namespace(ns) if ns_op_in_dir(&ns, dir) => {
                    apply_ns_op(&mut self.ns_durable, &ns);
                }
                other => self.pending.push(other),
            }
        }
    }
}

fn apply_data_op(content: &mut Vec<u8>, op: &DataOp) {
    match op {
        DataOp::Write { position, bytes } => {
            let position = usize::try_from(*position).expect("simulated file fits in memory");
            let end = position + bytes.len();
            if content.len() < end {
                content.resize(end, 0);
            }
            content[position..end].copy_from_slice(bytes);
        }
        DataOp::SetLen { len } => {
            let len = usize::try_from(*len).expect("simulated file fits in memory");
            content.resize(len, 0);
        }
    }
}

fn apply_ns_op(namespace: &mut BTreeMap<PathBuf, usize>, op: &NsOp) {
    match op {
        NsOp::Create { path, inode } => {
            namespace.insert(path.clone(), *inode);
        }
        NsOp::Rename { from, to } => {
            if let Some(inode) = namespace.remove(from) {
                namespace.insert(to.clone(), inode);
            }
        }
        NsOp::Remove { path } => {
            namespace.remove(path);
        }
    }
}

fn ns_op_in_dir(op: &NsOp, dir: &Path) -> bool {
    let parent = |path: &Path| path.parent().unwrap_or_else(|| Path::new(".")) == dir;
    match op {
        NsOp::Create { path, .. } | NsOp::Remove { path } => parent(path),
        NsOp::Rename { from, to } => parent(from) || parent(to),
    }
}

/// Shared handle to one simulated disk. Clones observe the same state.
#[derive(Clone)]
pub struct SimStorage {
    state: Arc<Mutex<SimState>>,
}

impl Default for SimStorage {
    fn default() -> Self {
        Self::new()
    }
}

impl SimStorage {
    pub fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(SimState::new())),
        }
    }

    /// Build an [`Env`] over this disk with a seeded deterministic RNG.
    pub fn env(&self, seed: u64) -> Env {
        Env {
            storage: Arc::new(self.clone()),
            clock: Arc::new(SimClock::new(0)),
            rng: Arc::new(SimRng::new(seed)),
        }
    }

    /// Declare a directory (and its ancestors) as existing, mirroring a
    /// tempdir created before the workload starts. Not a traced storage op.
    pub fn create_dir_all(&self, path: &Path) {
        let mut state = self.lock();
        let mut current = Some(path);
        while let Some(dir) = current {
            state.dirs.insert(dir.to_path_buf());
            current = dir.parent();
        }
    }

    pub fn set_fault(&self, plan: FaultPlan) {
        self.lock().plan = plan;
    }

    /// Whether a `sync_data` that fails loses what it was to write, as it can
    /// on Linux: the kernel marks the pages clean, so they still read back,
    /// and the next fsync succeeds without them. Off by default: the writes
    /// then stay pending, and a later fsync makes them durable.
    pub fn set_failed_sync_loses_writes(&self, loses: bool) {
        self.lock().failed_sync_loses_writes = loses;
    }

    /// Crash now: volatile state after the last sync is dropped.
    pub fn crash(&self) {
        self.lock().materialize_crash(0, None);
    }

    pub fn reboot(&self) {
        self.lock().crashed = false;
    }

    pub fn has_crashed(&self) -> bool {
        self.lock().crashed
    }

    /// How many changes nobody had synced when [`FaultPlan::CrashKeeping`]
    /// struck, and so how many digits its `kept` has there.
    pub fn unsynced_at_crash(&self) -> u32 {
        self.lock().unsynced_at_crash
    }

    /// Let operation `op` fail as well as what the plan says: for a fault in
    /// the middle of what the caller does about an earlier one, in one call.
    pub fn fail_first(&self, op: u64, kind: io::ErrorKind) {
        self.lock().fails_first = Some((op, kind));
    }

    pub fn op_count(&self) -> u64 {
        self.lock().next_op
    }

    pub fn trace(&self) -> Vec<TraceEntry> {
        self.lock().trace.clone()
    }

    pub fn snapshot(&self) -> SimDiskState {
        let state = self.lock();
        SimDiskState {
            files: state
                .ns_durable
                .iter()
                .map(|(path, inode)| (path.clone(), state.inodes[*inode].durable.clone()))
                .collect(),
            dirs: state.dirs.clone(),
        }
    }

    /// Reset the whole simulation to a rebooted disk holding `disk`. The op
    /// counter, trace, and fault plan restart from zero.
    pub fn restore(&self, disk: &SimDiskState) {
        let mut state = self.lock();
        let epoch = state.epoch + 1;
        let failed_sync_loses_writes = state.failed_sync_loses_writes;
        *state = SimState::new();
        state.epoch = epoch;
        state.failed_sync_loses_writes = failed_sync_loses_writes;
        state.dirs = disk.dirs.clone();
        for (path, bytes) in &disk.files {
            let inode = state.inodes.len();
            state.inodes.push(Inode {
                durable: bytes.clone(),
                visible: bytes.clone(),
            });
            state.ns_visible.insert(path.clone(), inode);
            state.ns_durable.insert(path.clone(), inode);
        }
    }

    /// Flip bits in one durable byte of a quiescent file.
    pub fn corrupt(&self, path: &Path, byte_index: usize, xor_mask: u8) {
        let mut state = self.lock();
        let inode = *state
            .ns_durable
            .get(path)
            .expect("corrupt target must be durable");
        let inode = &mut state.inodes[inode];
        inode.durable[byte_index] ^= xor_mask;
        inode.visible[byte_index] ^= xor_mask;
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, SimState> {
        self.state.lock().expect("sim state lock")
    }
}

impl Storage for SimStorage {
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Box<dyn StorageFile>> {
        let mut state = self.lock();
        state.begin_op(TraceKind::Open, path, 0)?;
        let existing = state.ns_visible.get(path).copied();
        let inode = match (mode, existing) {
            (OpenMode::Read | OpenMode::ReadWrite, Some(inode)) => inode,
            (OpenMode::Read | OpenMode::ReadWrite, None) => {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "no such simulated file",
                ));
            }
            (OpenMode::CreateNew | OpenMode::CreateNewPrivate, Some(_)) => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "simulated file already exists",
                ));
            }
            (OpenMode::CreateAppend, Some(inode)) => inode,
            (OpenMode::CreateNew | OpenMode::CreateNewPrivate | OpenMode::CreateAppend, None) => {
                state.require_dir(path.parent().unwrap_or_else(|| Path::new("/")))?;
                let inode = state.inodes.len();
                state.inodes.push(Inode::default());
                state.ns_visible.insert(path.to_path_buf(), inode);
                state.pending.push(PendingOp::Namespace(NsOp::Create {
                    path: path.to_path_buf(),
                    inode,
                }));
                inode
            }
        };
        Ok(Box::new(SimFile {
            state: Arc::clone(&self.state),
            path: path.to_path_buf(),
            inode,
            position: 0,
            epoch: state.epoch,
            writable: mode != OpenMode::Read,
        }))
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        let mut state = self.lock();
        state.begin_op(TraceKind::ReadFile, path, 0)?;
        let inode = state.visible_inode(path)?;
        Ok(state.inodes[inode].visible.clone())
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let mut state = self.lock();
        state.begin_op(TraceKind::Rename, from, 0)?;
        let inode = state.visible_inode(from)?;
        state.require_dir(to.parent().unwrap_or_else(|| Path::new("/")))?;
        state.ns_visible.remove(from);
        state.ns_visible.insert(to.to_path_buf(), inode);
        state.pending.push(PendingOp::Namespace(NsOp::Rename {
            from: from.to_path_buf(),
            to: to.to_path_buf(),
        }));
        Ok(())
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        let mut state = self.lock();
        state.begin_op(TraceKind::RemoveFile, path, 0)?;
        state.visible_inode(path)?;
        state.ns_visible.remove(path);
        state.pending.push(PendingOp::Namespace(NsOp::Remove {
            path: path.to_path_buf(),
        }));
        Ok(())
    }

    fn exists(&self, path: &Path) -> io::Result<bool> {
        let mut state = self.lock();
        state.begin_op(TraceKind::Exists, path, 0)?;
        Ok(state.ns_visible.contains_key(path) || state.dirs.contains(path))
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntryInfo>> {
        let mut state = self.lock();
        state.begin_op(TraceKind::ReadDir, path, 0)?;
        state.require_dir(path)?;
        Ok(state
            .ns_visible
            .keys()
            .filter(|entry| entry.parent() == Some(path))
            .map(|entry| DirEntryInfo {
                path: entry.clone(),
                is_regular_file: true,
            })
            .collect())
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        let mut state = self.lock();
        state.begin_op(TraceKind::SyncDir, path, 0)?;
        state.require_dir(path)?;
        state.promote_dir(path);
        Ok(())
    }
}

struct SimFile {
    state: Arc<Mutex<SimState>>,
    path: PathBuf,
    inode: usize,
    position: u64,
    epoch: u64,
    writable: bool,
}

fn lock_handle(
    state: &Arc<Mutex<SimState>>,
    epoch: u64,
) -> io::Result<std::sync::MutexGuard<'_, SimState>> {
    let state = state.lock().expect("sim state lock");
    if state.epoch != epoch {
        return Err(io::Error::other("file handle lost in simulated crash"));
    }
    Ok(state)
}

impl Read for SimFile {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let mut state = lock_handle(&self.state, self.epoch)?;
        state.begin_op(TraceKind::HandleRead, &self.path, 0)?;
        let content = &state.inodes[self.inode].visible;
        let position = usize::try_from(self.position).expect("simulated file fits in memory");
        if position >= content.len() {
            return Ok(0);
        }
        let count = buffer.len().min(content.len() - position);
        buffer[..count].copy_from_slice(&content[position..position + count]);
        self.position += count as u64;
        Ok(count)
    }
}

impl Write for SimFile {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        if !self.writable {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "simulated file handle is read-only",
            ));
        }
        let mut state = lock_handle(&self.state, self.epoch)?;
        if state.crashed {
            return Err(io::Error::other("simulated storage is down until reboot"));
        }
        let index = state.next_op;
        state.next_op += 1;
        state.trace.push(TraceEntry {
            index,
            kind: TraceKind::HandleWrite,
            path: self.path.clone(),
            len: buffer.len() as u64,
        });
        state.check_fails_first(index)?;
        match state.plan {
            FaultPlan::CrashBefore(op) if op == index => {
                state.materialize_crash(0, None);
                return Err(io::Error::other("simulated crash before write"));
            }
            FaultPlan::CrashKeeping { op, kept } if op == index => {
                state.crash_keeping(kept);
                return Err(io::Error::other("simulated crash before write"));
            }
            FaultPlan::CrashDuringWrite { op, byte_cut } if op == index => {
                let torn = buffer[..byte_cut.min(buffer.len())].to_vec();
                let prefix = state.pending.len();
                state.materialize_crash(prefix, Some((self.inode, self.position, torn)));
                return Err(io::Error::other("simulated crash tore this write"));
            }
            FaultPlan::FailOp { op, kind } if op == index => {
                return Err(io::Error::new(kind, "injected storage failure"));
            }
            // Writes do NOT go through `begin_op`, so every plan has to be
            // handled twice — here and there. A variant added only there
            // reaches opens, renames, unlinks and fsyncs while writes keep
            // succeeding, which is not a disk any hardware produces: a test
            // built on it passes because its fault never fully applied.
            FaultPlan::FailOpsFrom { op, kind } if index >= op => {
                return Err(io::Error::new(kind, "injected storage failure"));
            }
            _ => {}
        }
        let op = DataOp::Write {
            position: self.position,
            bytes: buffer.to_vec(),
        };
        apply_data_op(&mut state.inodes[self.inode].visible, &op);
        state.pending.push(PendingOp::Data {
            inode: self.inode,
            op,
        });
        self.position += buffer.len() as u64;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Seek for SimFile {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        let mut state = lock_handle(&self.state, self.epoch)?;
        state.begin_op(TraceKind::HandleSeek, &self.path, 0)?;
        let length = state.inodes[self.inode].visible.len() as i128;
        let target = match position {
            SeekFrom::Start(offset) => i128::from(offset),
            SeekFrom::End(delta) => length + i128::from(delta),
            SeekFrom::Current(delta) => i128::from(self.position) + i128::from(delta),
        };
        let target = u64::try_from(target).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "seek before start of file")
        })?;
        self.position = target;
        Ok(target)
    }
}

impl StorageFile for SimFile {
    fn sync_data(&mut self) -> io::Result<()> {
        let mut state = lock_handle(&self.state, self.epoch)?;
        if let Err(error) = state.begin_op(TraceKind::HandleSyncData, &self.path, 0) {
            if state.failed_sync_loses_writes {
                state.lose_writes(self.inode);
            }
            return Err(error);
        }
        state.promote_file(self.inode);
        Ok(())
    }

    fn set_len(&mut self, len: u64) -> io::Result<()> {
        if !self.writable {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "simulated file handle is read-only",
            ));
        }
        let mut state = lock_handle(&self.state, self.epoch)?;
        state.begin_op(TraceKind::HandleSetLen, &self.path, 0)?;
        let op = DataOp::SetLen { len };
        apply_data_op(&mut state.inodes[self.inode].visible, &op);
        state.pending.push(PendingOp::Data {
            inode: self.inode,
            op,
        });
        Ok(())
    }

    fn len(&self) -> io::Result<u64> {
        let mut state = lock_handle(&self.state, self.epoch)?;
        state.begin_op(TraceKind::HandleLen, &self.path, 0)?;
        Ok(state.inodes[self.inode].visible.len() as u64)
    }
}

/// Settable clock. Plumbing only: nothing in the crate consumes time yet.
pub struct SimClock {
    millis: AtomicI64,
}

impl SimClock {
    pub fn new(millis: i64) -> Self {
        Self {
            millis: AtomicI64::new(millis),
        }
    }

    pub fn set(&self, millis: i64) {
        self.millis.store(millis, Ordering::SeqCst);
    }

    pub fn advance(&self, delta_millis: i64) {
        self.millis.fetch_add(delta_millis, Ordering::SeqCst);
    }
}

impl Clock for SimClock {
    fn now_millis(&self) -> i64 {
        self.millis.load(Ordering::SeqCst)
    }
}

/// SplitMix64. Print the seed on failure so a sweep replays exactly.
pub struct SimRng {
    state: Mutex<u64>,
}

impl SimRng {
    pub fn new(seed: u64) -> Self {
        Self {
            state: Mutex::new(seed),
        }
    }

    fn next_u64(&self) -> u64 {
        let mut state = self.state.lock().expect("sim rng lock");
        *state = state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = *state;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^ (mixed >> 31)
    }
}

impl Rng for SimRng {
    fn next_u128(&self) -> u128 {
        (u128::from(self.next_u64()) << 64) | u128::from(self.next_u64())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        ActiveSegment, Durability, LogRecord, RangeLineage, SegmentConfig, SegmentDescriptor,
    };
    use std::collections::BTreeMap;
    use std::ffi::OsString;
    use uuid::Uuid;

    fn descriptor() -> SegmentDescriptor {
        SegmentDescriptor {
            segment_id: Uuid::from_u128(1),
            topic: "events.v1".to_owned(),
            topic_epoch: 7,
            lineage: RangeLineage::root(Uuid::from_u128(2)),
            base_offset: 40,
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
            producer_id: Uuid::from_u128(3),
            producer_epoch: 0,
            sequence,
            timestamp_millis: 1_700_000_000_000 + sequence as i64,
            attributes: 0,
            key: b"key".to_vec(),
            value: value.to_vec(),
        }
    }

    fn run_workload(env: &Env, directory: &Path) {
        let path = directory.join("twin.active");
        let mut segment = ActiveSegment::create_in(env, &path, descriptor(), config()).unwrap();
        segment
            .append(record(0, b"alpha"), Durability::Fsync)
            .unwrap();
        segment
            .append(record(1, b"beta"), Durability::Buffered)
            .unwrap();
        segment
            .append(record(2, b"gamma"), Durability::Fsync)
            .unwrap();
        drop(segment.seal().unwrap());
    }

    fn by_file_name(files: BTreeMap<PathBuf, Vec<u8>>) -> BTreeMap<OsString, Vec<u8>> {
        files
            .into_iter()
            .map(|(path, bytes)| (path.file_name().expect("file name").to_owned(), bytes))
            .collect()
    }

    #[test]
    fn read_only_handles_and_missing_directories_are_rejected_like_the_real_fs() {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new("/log"));
        let storage = sim.env(1).storage;

        // Creating a file under a directory that does not exist must fail.
        let missing_parent = storage
            .open(Path::new("/absent/file"), OpenMode::CreateAppend)
            .err()
            .expect("open under a missing directory must fail");
        assert_eq!(missing_parent.kind(), io::ErrorKind::NotFound);
        // Listing or syncing a missing directory must fail, not report empty.
        assert_eq!(
            storage.read_dir(Path::new("/absent")).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert_eq!(
            storage.sync_dir(Path::new("/absent")).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );

        // A read-only handle must reject mutation.
        let mut writer = storage
            .open(Path::new("/log/file"), OpenMode::CreateNew)
            .unwrap();
        writer.write_all(b"bytes").unwrap();
        writer.sync_data().unwrap();
        let mut reader = storage
            .open(Path::new("/log/file"), OpenMode::Read)
            .unwrap();
        assert_eq!(
            reader.write(b"x").unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
        assert_eq!(
            reader.set_len(0).unwrap_err().kind(),
            io::ErrorKind::PermissionDenied
        );
    }

    #[test]
    fn identical_workload_produces_byte_identical_durable_files_on_real_and_sim_storage() {
        let real_dir = tempfile::tempdir().unwrap();
        run_workload(&Env::real(), real_dir.path());
        let real_files: BTreeMap<OsString, Vec<u8>> = std::fs::read_dir(real_dir.path())
            .unwrap()
            .map(|entry| {
                let entry = entry.unwrap();
                (entry.file_name(), std::fs::read(entry.path()).unwrap())
            })
            .collect();

        let sim = SimStorage::new();
        sim.create_dir_all(Path::new("/log"));
        run_workload(&sim.env(0x5eed), Path::new("/log"));
        let sim_files = by_file_name(sim.snapshot().files);

        assert_eq!(sim_files, real_files);
    }

    #[test]
    fn unsynced_writes_and_renames_do_not_survive_a_plain_crash() {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new("/log"));
        let env = sim.env(1);
        let root = Path::new("/log");
        let mut segment =
            ActiveSegment::create_in(&env, root.join("crash.active"), descriptor(), config())
                .unwrap();
        let durable_before = sim.snapshot();
        segment
            .append(record(0, b"buffered only"), Durability::Buffered)
            .unwrap();
        sim.crash();
        assert!(segment
            .append(record(1, b"after crash"), Durability::Fsync)
            .is_err());
        assert_eq!(sim.snapshot(), durable_before);

        sim.reboot();
        let recovered = ActiveSegment::recover_in(&env, root.join("crash.active")).unwrap();
        assert_eq!(recovered.next_offset(), 40);
    }

    /// `FailOpsFrom` says EVERY operation, and writes are an operation.
    ///
    /// They are also the one kind that does not route through `begin_op` — the
    /// dispatch is duplicated in `SimFile::write` — so the variant shipped
    /// failing opens, renames, unlinks and fsyncs while writes kept succeeding.
    /// That is not a disk any hardware produces, and a rollback or
    /// write-failure test built on it would have passed because its fault never
    /// fully applied.
    #[test]
    fn fail_ops_from_stops_writes_too_not_only_the_operations_begin_op_sees() {
        use std::io::Write;

        let sim = SimStorage::new();
        sim.create_dir_all(Path::new("/log"));
        let env = sim.env(3);
        let mut file = env
            .storage
            .open(Path::new("/log/bad-disk"), crate::env::OpenMode::CreateNew)
            .unwrap();
        // Healthy first, so the failure below is attributable to the fault
        // rather than to the handle never having worked.
        file.write_all(b"before")
            .expect("a healthy disk accepts writes");

        sim.set_fault(FaultPlan::FailOpsFrom {
            op: sim.op_count(),
            kind: io::ErrorKind::PermissionDenied,
        });

        let refused = file
            .write_all(b"after")
            .expect_err("a disk that has gone bad must refuse writes");
        assert_eq!(refused.kind(), io::ErrorKind::PermissionDenied);

        // And the operations `begin_op` does see are refused as well, so this
        // pins BOTH halves of the dispatch rather than swapping which one is
        // broken.
        assert!(
            file.sync_data().is_err(),
            "the same fault must refuse an fsync"
        );
        assert!(
            env.storage
                .rename(Path::new("/log/bad-disk"), Path::new("/log/moved"))
                .is_err(),
            "the same fault must refuse a rename"
        );
        assert!(
            env.storage.remove_file(Path::new("/log/bad-disk")).is_err(),
            "the same fault must refuse an unlink"
        );

        // Not a crash: the point of this variant is a disk that keeps failing
        // while the process stays up, which is what makes a recovery path
        // observable at all.
        assert!(
            !sim.has_crashed(),
            "FailOpsFrom must not crash the simulation"
        );
    }

    #[test]
    fn snapshot_and_restore_round_trip_resets_ops_and_faults() {
        let sim = SimStorage::new();
        sim.create_dir_all(Path::new("/log"));
        let env = sim.env(2);
        drop(ActiveSegment::create_in(&env, "/log/reset.active", descriptor(), config()).unwrap());
        let disk = sim.snapshot();
        sim.set_fault(FaultPlan::CrashBefore(sim.op_count() + 1));
        sim.restore(&disk);
        assert_eq!(sim.op_count(), 0);
        assert!(!sim.has_crashed());
        assert_eq!(sim.snapshot(), disk);
        ActiveSegment::recover_in(&env, "/log/reset.active").unwrap();
    }

    /// #729: a disk round-trips through the fuzz-seed bundle byte for byte,
    /// directories included, so a seed written from a real workload restores
    /// as that workload's disk.
    #[test]
    fn a_disk_round_trips_through_a_bundle() {
        let mut disk = SimDiskState::default();
        disk.files
            .insert(PathBuf::from("/log/a.segment"), vec![1, 2, 3]);
        disk.files
            .insert(PathBuf::from("/log/sub/b.index"), Vec::new());
        disk.dirs.insert(PathBuf::from("/"));
        disk.dirs.insert(PathBuf::from("/log"));
        disk.dirs.insert(PathBuf::from("/log/sub"));
        let bundle = disk.to_bundle();
        assert_eq!(SimDiskState::from_bundle(&bundle), disk);
    }

    /// #729: the bundle is fuzzer input, so reading one never panics and
    /// keeps every whole entry before the first malformed one.
    #[test]
    fn a_damaged_bundle_keeps_its_whole_entries_and_never_panics() {
        let mut disk = SimDiskState::default();
        disk.files.insert(PathBuf::from("/log/a"), vec![7; 10]);
        let mut bundle = disk.to_bundle();
        // A second entry whose length runs past the end.
        bundle.extend_from_slice(&[0, 6]);
        bundle.extend_from_slice(b"/log/b");
        bundle.extend_from_slice(&u32::MAX.to_be_bytes());
        bundle.push(1);
        let read = SimDiskState::from_bundle(&bundle);
        assert_eq!(read.files.len(), 1);
        assert_eq!(read.files[Path::new("/log/a")], vec![7; 10]);

        // A relative path, a non-UTF-8 path and a NUL are skipped, not
        // trusted.
        let mut odd = Vec::new();
        for path in [&b"relative"[..], &[0xff, 0xfe][..], &b"/nul\0x"[..]] {
            odd.extend_from_slice(&(path.len() as u16).to_be_bytes());
            odd.extend_from_slice(path);
            odd.extend_from_slice(&1_u32.to_be_bytes());
            odd.push(0);
        }
        assert!(SimDiskState::from_bundle(&odd).files.is_empty());

        for len in 0..bundle.len() {
            let _ = SimDiskState::from_bundle(&bundle[..len]);
        }
        let sim = SimStorage::new();
        sim.restore(&SimDiskState::from_bundle(&bundle));
        assert_eq!(sim.snapshot().files.len(), 1);
    }
}
