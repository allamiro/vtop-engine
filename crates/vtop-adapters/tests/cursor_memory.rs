//! What the engine keeps for each file between passes (#736): a cursor, for
//! as long as it runs, for every file its patterns have matched.
//!
//! One test, in a binary of its own: the counter is the process's.

use std::alloc::{GlobalAlloc, Layout, System};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use vtop_adapters::{DiscoveredSource, FileSource, SourceAdapter};
use vtop_core::checksum::PrefixChain;
use vtop_core::types::{ContentFingerprint, TelemetryFormat};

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

/// How many files: both fill the same share of the cursors' table, whose
/// size is a power of two (2,048 and 8,192 places).
const FEW: usize = 1_700;
const MANY: usize = 6_800;

const TEXT: &[u8] = b"one line\nand another\n";

fn sources(dir: &Path, files: usize) -> Vec<DiscoveredSource> {
    let source = |n| DiscoveredSource {
        source_type: vtop_core::types::SourceType::File,
        source_name: format!("{}/application-{n:08}.log", dir.display()),
        format: TelemetryFormat::Raw,
    };
    (0..files).map(source).collect()
}

fn names(sources: &[DiscoveredSource]) -> usize {
    sources.iter().map(|source| source.source_name.len()).sum()
}

/// One pass over `sources`, everything it read committed, and what the engine
/// takes out of the source after each pass taken. Returns how many records
/// there were.
async fn pass(source: &mut FileSource, sources: &[DiscoveredSource]) -> usize {
    let report = source
        .read_all_batch_candidates(sources, 100, 1 << 20, Duration::ZERO)
        .await
        .unwrap();
    let mut records = 0;
    for outcome in report.outcomes {
        for read in outcome.result.unwrap() {
            if !read.records.is_empty() {
                records += read.records.len();
                source.commit_progress(&read.progress_end).await.unwrap();
            }
        }
    }
    source.take_unfinished();
    source.take_at_end();
    records
}

/// What the source holds, beside a name for each cursor, once `files` files
/// are read, committed and found unchanged.
async fn archived(files: usize) -> usize {
    let dir = tempfile::tempdir().unwrap();
    let sources = sources(dir.path(), files);
    for source in &sources {
        std::fs::write(&source.source_name, TEXT).unwrap();
    }
    let before = LIVE.load(Ordering::Relaxed);
    let mut source = FileSource::new(vec![], TelemetryFormat::Raw, false);
    let mut records = 0;
    // A pass reads a bounded number of files.
    loop {
        let read = pass(&mut source, &sources).await;
        records += read;
        if read == 0 {
            break;
        }
    }
    assert_eq!(records, 2 * files);
    LIVE.load(Ordering::Relaxed) - before - names(&sources)
}

/// The same after a restart, before any file is read.
fn seeded(files: usize) -> usize {
    let sources = sources(Path::new("/var/log/application"), files);
    let page = ContentFingerprint::of(TEXT);
    let mut chain = PrefixChain::new();
    chain.update(TEXT);
    let end = TEXT.len() as u64;
    let before = LIVE.load(Ordering::Relaxed);
    let mut source = FileSource::new(vec![], TelemetryFormat::Raw, false);
    for (inode, at) in (1..).zip(&sources) {
        let path = &at.source_name;
        let (content, tail) = (page.clone(), page.clone());
        source.seed_committed_from(path, end, Some(inode), Some(end), content, tail);
        source.seed_prefix_digest(path, end, Some(chain.digest()));
    }
    LIVE.load(Ordering::Relaxed) - before - names(&sources)
}

#[tokio::test]
async fn what_a_file_keeps_between_passes_is_bounded() {
    let each = |few: usize, many: usize| many.saturating_sub(few) / (MANY - FEW);
    // Once for what a first run sets up.
    archived(FEW).await;
    let after_a_pass = each(archived(FEW).await, archived(MANY).await);
    let after_a_restart = each(seeded(FEW), seeded(MANY));
    println!(
        "a cursor beside its name: {after_a_pass} bytes a file after a pass, {after_a_restart} \
         after a restart"
    );
    assert!(
        after_a_pass <= 700,
        "{after_a_pass} bytes a file kept after a pass, at most 700"
    );
    assert!(
        after_a_restart <= 600,
        "{after_a_restart} bytes a file kept after a restart, at most 600"
    );
}
