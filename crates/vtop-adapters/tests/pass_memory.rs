//! What one read pass takes for each file beside what stays (#736).
//!
//! One test, in a binary of its own: the counter is the process's.

use std::alloc::{GlobalAlloc, Layout, System};
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};
use std::time::Duration;

use vtop_adapters::file_source::PassLimit;
use vtop_adapters::{DiscoveredSource, FileSource, SourceAdapter};
use vtop_core::checksum::PrefixChain;
use vtop_core::types::{ContentFingerprint, SourceType, TelemetryFormat};

/// The system allocator, counting the bytes in use and the most there were.
struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn grew(by: usize) {
    PEAK.fetch_max(
        LIVE.fetch_add(by, Ordering::Relaxed) + by,
        Ordering::Relaxed,
    );
}

// SAFETY: every call goes to `System` unchanged; the counters are beside it.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        grew(layout.size());
        System.alloc(layout)
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
        System.dealloc(pointer, layout)
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Both fill the same share of a list that doubles.
const FEW: usize = 1_700;
const MANY: usize = 6_800;
/// As many files as one pass takes in.
const TAKEN_IN: usize = 256;
/// New files in the last pass: so few that the list of cursors does not grow.
const NEW: usize = 40;
/// The threads that read: as many as a pass reads files at a time.
const THREADS: usize = 8;
const TEXT: &[u8] = b"one line\nand another\n";

/// What one pass takes above what was there before it.
struct Taken {
    /// The most at once, its report included.
    peak: usize,
    /// What is still there without the report.
    left: usize,
    /// How many files gave records.
    read: usize,
}

async fn pass(source: &mut FileSource, sources: &[DiscoveredSource], commit: bool) -> Taken {
    let limit = PassLimit {
        files: TAKEN_IN,
        bytes: 1 << 26,
    };
    source.limit_next_pass(Some(limit), Default::default());
    let before = LIVE.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let report = source
        .read_all_batch_candidates(sources, 100, 1 << 20, Duration::ZERO)
        .await
        .unwrap();
    let peak = PEAK.load(Ordering::Relaxed) - before;
    let ends: Vec<_> = report
        .outcomes
        .into_iter()
        .flat_map(|outcome| outcome.result.unwrap())
        .filter(|read| !read.is_empty())
        .map(|read| read.progress_end)
        .collect();
    let left = LIVE.load(Ordering::Relaxed).saturating_sub(before);
    if commit {
        for end in &ends {
            source.commit_progress(end).await.unwrap();
        }
    }
    let read = ends.len();
    Taken { peak, left, read }
}

const PASSES: [&str; 4] = [
    "an archive, most files left for later",
    "the first after a restart",
    "an idle one",
    "an archive, most files archived",
];

/// Each of [`PASSES`] over `files` files. The first opens few of them, the
/// second every one, the third none, and the last only new ones, for each of
/// which it looks whether it was read under another name.
async fn passes(files: usize, whole_file: bool) -> [Taken; 4] {
    let dir = tempfile::tempdir().unwrap();
    let at = |n: usize| format!("{}/application-{n:08}.log", Path::new(dir.path()).display());
    let list = |files: usize| -> Vec<DiscoveredSource> {
        let of = |n| DiscoveredSource {
            source_type: SourceType::File,
            source_name: at(n),
            format: TelemetryFormat::Raw,
        };
        (0..files).map(of).collect()
    };
    let mut sources = list(files);
    for source in &sources {
        std::fs::write(&source.source_name, TEXT).unwrap();
    }
    let mut source = FileSource::with_mode(vec![], TelemetryFormat::Raw, false, whole_file);
    // The first pass makes the cursors, which stay.
    pass(&mut source, &sources, true).await;
    let archive = pass(&mut source, &sources, true).await;

    let page = ContentFingerprint::of(TEXT);
    let mut chain = PrefixChain::new();
    chain.update(TEXT);
    let end = TEXT.len() as u64;
    let mut source = FileSource::with_mode(vec![], TelemetryFormat::Raw, false, whole_file);
    for DiscoveredSource { source_name, .. } in &sources {
        let inode = std::fs::metadata(source_name).unwrap().ino();
        let (content, tail) = (page.clone(), page.clone());
        source.seed_committed_from(source_name, end, Some(inode), Some(end), content, tail);
        source.seed_prefix_digest(source_name, end, Some(chain.digest()));
    }
    let restart = pass(&mut source, &sources, false).await;
    let idle = pass(&mut source, &sources, false).await;

    sources = list(files + NEW);
    for source in &sources[files..] {
        std::fs::write(&source.source_name, TEXT).unwrap();
    }
    let archived = pass(&mut source, &sources, true).await;
    let read = [archive.read, restart.read, idle.read, archived.read];
    assert_eq!(read, [TAKEN_IN, 0, 0, NEW]);
    [archive, restart, idle, archived]
}

/// A pass takes little for a file it only looks at, and keeps nothing for one
/// when it is over. Before #736 it took from 1.7 to 2.0 KB for each file,
/// whatever became of it.
#[test]
fn what_a_pass_takes_for_each_file_is_bounded() {
    // The runtime starts another thread for a read when no thread is idle yet
    // again, and never needs more than one for each read at a time. On a busy
    // machine that was over a hundred in one pass, which takes 100 KB whatever
    // the number of files. So all there may be are started here.
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(THREADS)
        .thread_keep_alive(Duration::from_secs(3_600))
        .build()
        .unwrap();
    let all_there = Arc::new(Barrier::new(THREADS));
    let start = |_| {
        let all_there = all_there.clone();
        runtime.spawn_blocking(move || all_there.wait())
    };
    let started: Vec<_> = (0..THREADS).map(start).collect();
    runtime.block_on(async {
        for thread in started {
            thread.await.unwrap();
        }
        each_pass_is_within_its_limits().await;
    });
}

async fn each_pass_is_within_its_limits() {
    // What else is allocated once, whatever the number of files.
    passes(FEW, false).await;
    let bounds = [150, 700, 150, 400];
    let mut over = Vec::new();
    for (mode, whole_file) in [("lines", false), ("whole files", true)] {
        let (few, many) = (
            passes(FEW, whole_file).await,
            passes(MANY, whole_file).await,
        );
        for (((name, few), many), bound) in PASSES.iter().zip(few).zip(many).zip(bounds) {
            let a_file = |few: usize, many: usize| many.saturating_sub(few) / (MANY - FEW);
            let (peak, left) = (a_file(few.peak, many.peak), a_file(few.left, many.left));
            println!("PASS {mode}, {name}: {peak} bytes a file, {left} left (limits {bound}, 20)");
            if peak > bound || left > 20 {
                over.push(format!("{mode}, {name}"));
            }
        }
    }
    assert!(over.is_empty(), "over the limit: {over:?}");
}
