//! A disk that decides in which order a commit's two syncs happen: the one of
//! the records and the one of the marker's temporary file (#596).
//!
//! It tells a commit that syncs both at once from one that does not by the
//! thread the marker is synced on, and orders only the former. The tests of the
//! broker use this file too.

#![allow(dead_code)]

use std::collections::HashSet;
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};
use std::thread::ThreadId;
use std::time::Duration;
use vtop_log::env::{DirEntryInfo, Env, OpenMode, Storage, StorageFile};
use vtop_log::sim::SimStorage;

/// Longer than any thread here needs, also on a busy machine.
pub const LONG: Duration = Duration::from_secs(20);
/// Long enough to see something that came too early.
pub const SHORT: Duration = Duration::from_millis(300);

#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum Order {
    #[default]
    Free,
    RecordsFirst,
    MarkerFirst,
    /// Neither sync is done before the other has begun.
    Together,
}

/// What the next sync of a file comes to.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum Next {
    #[default]
    Done,
    Fails,
    Panics,
}

#[derive(Default)]
pub struct Syncs {
    pub begun: u64,
    pub done: u64,
    pub hold: bool,
    pub next: Next,
}

#[derive(Default)]
pub struct Seen {
    pub order: Order,
    pub records: Syncs,
    pub marker: Syncs,
    /// Markers begun, and of those the ones no longer waited for.
    pub markers_opened: u64,
    /// How many syncs of records had begun and were done when the newest marker
    /// was opened.
    records_before: (u64, u64),
    /// How many markers got their name.
    pub published: u64,
    /// The threads, other than the committing one, that synced a marker.
    pub threads: HashSet<ThreadId>,
    /// Whether the last marker was synced on such a thread.
    pub beside: bool,
    /// Somebody waited for [`LONG`] and went on without what it waited for.
    pub gave_up: bool,
}

#[derive(Default)]
pub struct Gate {
    seen: Mutex<Seen>,
    changed: Condvar,
}

impl Gate {
    pub fn change<T>(&self, with: impl FnOnce(&mut Seen) -> T) -> T {
        let result = with(&mut self.seen.lock().unwrap());
        self.changed.notify_all();
        result
    }

    /// Wait until `this`, or say that it never came.
    pub fn until(&self, this: impl Fn(&Seen) -> bool) -> bool {
        let seen = self.seen.lock().unwrap();
        let (mut seen, waited) = self
            .changed
            .wait_timeout_while(seen, LONG, |seen| !this(seen))
            .unwrap();
        seen.gave_up |= waited.timed_out();
        !waited.timed_out()
    }
}

/// `disk` behind a gate.
pub fn gated(disk: &SimStorage, seed: u64, order: Order) -> (Env, Arc<Gate>) {
    let gate = Arc::new(Gate::default());
    gate.change(|seen| seen.order = order);
    let env = Env {
        storage: Arc::new(GatedStorage {
            disk: disk.clone(),
            gate: Arc::clone(&gate),
        }),
        ..disk.env(seed)
    };
    (env, gate)
}

#[derive(Clone, Copy, PartialEq)]
enum What {
    Records,
    Marker,
    Other,
}

fn what(path: &Path) -> What {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("");
    if name.ends_with(".active") {
        What::Records
    } else if name.contains(".commit.") && name.ends_with(".tmp") {
        What::Marker
    } else {
        What::Other
    }
}

struct GatedStorage {
    disk: SimStorage,
    gate: Arc<Gate>,
}

struct GatedFile {
    file: Box<dyn StorageFile>,
    what: What,
    gate: Arc<Gate>,
    /// A marker somebody may still wait for.
    awaited: bool,
}

impl GatedFile {
    fn sync_records(&mut self) -> io::Result<()> {
        self.gate.change(|seen| seen.records.begun += 1);
        self.gate.until(|seen| {
            let marker_waits = seen.marker.done < seen.markers_opened;
            !seen.records.hold
                && match seen.order {
                    Order::MarkerFirst => !marker_waits,
                    Order::Together => !marker_waits || seen.marker.begun == seen.markers_opened,
                    Order::Free | Order::RecordsFirst => true,
                }
        });
        let next = self
            .gate
            .change(|seen| std::mem::take(&mut seen.records.next));
        let synced = match next {
            Next::Done => self.file.sync_data(),
            Next::Fails | Next::Panics => Err(io::Error::other("the disk refuses the records")),
        };
        self.gate.change(|seen| seen.records.done += 1);
        assert_ne!(next, Next::Panics, "the sync of the records panics");
        synced
    }

    fn sync_marker(&mut self) -> io::Result<()> {
        let thread = std::thread::current();
        let beside = thread.name() == Some("commit-marker");
        self.gate.change(|seen| {
            seen.marker.begun += 1;
            seen.beside = beside;
            if beside {
                seen.threads.insert(thread.id());
            }
        });
        self.gate.until(|seen| {
            !seen.marker.hold
                && match seen.order {
                    Order::RecordsFirst if beside => seen.records.done > seen.records_before.1,
                    Order::Together if beside => seen.records.begun > seen.records_before.0,
                    _ => true,
                }
        });
        let next = self
            .gate
            .change(|seen| std::mem::take(&mut seen.marker.next));
        let synced = match next {
            Next::Done => self.file.sync_data(),
            Next::Fails | Next::Panics => Err(io::Error::other("the disk refuses the marker")),
        };
        self.no_longer_awaited();
        assert_ne!(next, Next::Panics, "the sync of the marker panics");
        synced
    }

    fn no_longer_awaited(&mut self) {
        if std::mem::take(&mut self.awaited) {
            self.gate.change(|seen| seen.marker.done += 1);
        }
    }
}

impl Drop for GatedFile {
    /// One that could not be written is never synced.
    fn drop(&mut self) {
        self.no_longer_awaited();
    }
}

impl Read for GatedFile {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.file.read(buffer)
    }
}

impl Write for GatedFile {
    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.file.write(buffer)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl Seek for GatedFile {
    fn seek(&mut self, position: SeekFrom) -> io::Result<u64> {
        self.file.seek(position)
    }
}

impl StorageFile for GatedFile {
    fn sync_data(&mut self) -> io::Result<()> {
        match self.what {
            What::Records => self.sync_records(),
            What::Marker => self.sync_marker(),
            What::Other => self.file.sync_data(),
        }
    }

    fn set_len(&mut self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }

    fn len(&self) -> io::Result<u64> {
        self.file.len()
    }
}

impl Storage for GatedStorage {
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Box<dyn StorageFile>> {
        let file = self.disk.open(path, mode)?;
        let what = what(path);
        if what == What::Marker {
            self.gate.change(|seen| {
                seen.markers_opened += 1;
                seen.records_before = (seen.records.begun, seen.records.done);
            });
        }
        Ok(Box::new(GatedFile {
            file,
            what,
            gate: Arc::clone(&self.gate),
            awaited: what == What::Marker,
        }))
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.disk.read(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        if what(from) == What::Marker {
            self.gate.change(|seen| seen.published += 1);
        }
        self.disk.rename(from, to)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        self.disk.remove_file(path)
    }

    fn exists(&self, path: &Path) -> io::Result<bool> {
        self.disk.exists(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<DirEntryInfo>> {
        self.disk.read_dir(path)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.disk.sync_dir(path)
    }
}

/// What to keep of `unsynced` changes, for [`FaultPlan::CrashKeeping`]: every
/// combination while there are at most `most`, and else as many, spread out.
/// The first keeps nothing and the second everything.
///
/// [`FaultPlan::CrashKeeping`]: vtop_log::sim::FaultPlan::CrashKeeping
pub fn what_to_keep(unsynced: u32, most: u64) -> Vec<u64> {
    let all = 3_u64.saturating_pow(unsynced.min(40));
    if all == 1 {
        return vec![0];
    }
    if all <= most {
        return [0, all - 1].into_iter().chain(1..all - 1).collect();
    }
    // Steps of a fraction that hits every digit. A multiple of 3 would leave the
    // lowest one, the oldest change, at 0 in every step.
    let mut step = (all as f64 * 0.618_033_988_749) as u64;
    if step % 3 == 0 {
        step += 1;
    }
    let mut kept = vec![0, all - 1];
    kept.extend((1..most - 1).map(|n| (u128::from(n) * u128::from(step) % u128::from(all)) as u64));
    kept
}
