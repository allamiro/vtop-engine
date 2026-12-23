//! What a discovery takes for each file it finds (#736). It runs at every
//! cycle over every file the patterns match, so its peak is part of the
//! engine's.
//!
//! One test, in a binary of its own: the counters are the process's.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use vtop_adapters::{FileSource, SourceAdapter};
use vtop_core::types::TelemetryFormat;

/// The system allocator, counting the bytes in use and the most there were.
struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every call goes to `System` unchanged; the counters are beside it.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let live = LIVE.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
        PEAK.fetch_max(live, Ordering::Relaxed);
        System.alloc(layout)
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        System.dealloc(pointer, layout)
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Files in a directory. `glob` holds the entries of one directory at a time,
/// so the same number at every size keeps them out of the difference.
const A_DIRECTORY: usize = 500;

/// The most a discovery of `files` files had in use at once, beside a name in
/// the list and one in the set of names already taken, and what the list it
/// returned holds beside the names, in bytes. How long a name is depends on
/// where the temporary directory is, so the names are not counted.
async fn discovery(files: usize) -> (usize, usize) {
    let dir = tempfile::tempdir().unwrap();
    for n in 0..files {
        let at = dir.path().join(format!("{:04}", n / A_DIRECTORY));
        if n.is_multiple_of(A_DIRECTORY) {
            std::fs::create_dir(&at).unwrap();
        }
        std::fs::write(at.join(format!("application-{n:08}.log")), "").unwrap();
    }
    let pattern = format!("{}/*/*.log", dir.path().display());
    let source = FileSource::new(vec![pattern], TelemetryFormat::Raw, false);
    let before = LIVE.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let found = source.discover_sources().await.unwrap();
    let peak = PEAK.load(Ordering::Relaxed) - before;
    let names: usize = found.iter().map(|source| source.source_name.len()).sum();
    let kept = LIVE.load(Ordering::Relaxed) - before - names;
    assert_eq!(found.len(), files);
    (peak - 2 * names, kept)
}

#[tokio::test]
async fn what_a_discovery_takes_for_each_file_is_bounded() {
    let (few, many) = (2_000, 8_000);
    // Once for what a first run sets up.
    discovery(few).await;
    let small = discovery(few).await;
    let large = discovery(many).await;
    let each = |small: usize, large: usize| large.saturating_sub(small) / (many - few);
    let (peak, kept) = (each(small.0, large.0), each(small.1, large.1));
    println!("a discovery: at most {peak} bytes a file beside its names, {kept} in the list");
    // With each file's `Metadata` in the list it is over 300.
    assert!(
        peak <= 220,
        "{peak} bytes a file at the peak beside its names, at most 220"
    );
    assert!(
        kept <= 40,
        "{kept} bytes a file beside its name in the list, at most 40"
    );
}
