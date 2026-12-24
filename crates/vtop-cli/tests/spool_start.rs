//! scratch: what the read of the ledger's spool rows takes at a start, on its own.
//!
//! One case a process: the counters are the process's, and memory the
//! allocator keeps would count for the next case.
#![cfg(target_os = "linux")]

#[path = "support/ledger.rs"]
mod support;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

use vtop_adapters::SyslogSpoolSource;
use vtop_core::types::{ContentFingerprint, ProgressMarker, SourceType};
use vtop_state::{CommittedCursor, SqliteStateStore, StateStore};

struct Counting;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
fn grew(by: usize) {
    PEAK.fetch_max(LIVE.fetch_add(by, Relaxed) + by, Relaxed);
}
// SAFETY: every call goes to `System` unchanged; the counters are beside it.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        grew(layout.size());
        System.alloc(layout)
    }
    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        LIVE.fetch_sub(layout.size(), Relaxed);
        System.dealloc(pointer, layout)
    }
}
#[global_allocator]
static ALLOCATOR: Counting = Counting;

extern "C" {
    fn sqlite3_status64(op: i32, current: *mut i64, highest: *mut i64, reset: i32) -> i32;
}
/// What SQLite's own allocator (not Rust's) has in use, and the most it had.
fn sqlite(reset: bool) -> (i64, i64) {
    let (mut current, mut highest) = (0, 0);
    // SAFETY: both pointers are to live locals; op 0 is SQLITE_STATUS_MEMORY_USED.
    let code = unsafe { sqlite3_status64(0, &mut current, &mut highest, i32::from(reset)) };
    assert_eq!(code, 0);
    (current, highest)
}
fn resident(field: &str) -> i64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap();
    let line = status.lines().find_map(|l| l.strip_prefix(field)).unwrap();
    line.trim()
        .trim_end_matches(" kB")
        .trim()
        .parse::<i64>()
        .unwrap()
        * 1024
}

fn dir() -> std::path::PathBuf {
    std::env::var("SPOOL_START_DIR").unwrap().into()
}
fn rows() -> u32 {
    std::env::var("SPOOL_START_ROWS").unwrap().parse().unwrap()
}

/// A ledger of files, and the same rows as spools.
#[tokio::test]
async fn make() {
    let ledger = support::Ledger::new().await;
    ledger.committed(0, rows()).await;
    // Real times: the helper's run past 24 hours beyond 86,400 rows.
    ledger
        .sql(
            "UPDATE batches SET created_at = strftime('%Y-%m-%dT%H:%M:%S', \
             1767225600 + CAST(substr(batch_id, 5) AS INTEGER), 'unixepoch') \
             || '.000000000+00:00'"
                .into(),
        )
        .await;
    let into = |name: &str| format!("VACUUM INTO '{}'", dir().join(name).display());
    ledger.sql(into("file.db")).await;
    let path = format!("/var/log/vtop/{}/@NUMBER@/application.log", "d".repeat(60));
    let marker = |end_byte| {
        serde_json::to_string(&ProgressMarker::SyslogSpool {
            spool_id: path.clone(),
            path: path.clone(),
            inode: Some(7),
            start_byte: 0,
            end_byte,
            received_time_start: None,
            received_time_end: None,
            file_size: Some(4_000),
            content_fingerprint: Some(ContentFingerprint {
                len: 4_000,
                sha256: "a1b2c3d4".repeat(8),
            }),
        })
        .unwrap()
    };
    let (start, end) = (marker(0), marker(4_000));
    println!(
        "a spool row's marker: {} bytes, its path {}",
        end.len(),
        path.len()
    );
    ledger
        .sql(format!(
            "UPDATE batches SET source_type = 'syslog_spool', \
             progress_start_json = replace('{start}', '@NUMBER@', substr(batch_id, 5)), \
             progress_end_json = replace('{end}', '@NUMBER@', substr(batch_id, 5))"
        ))
        .await;
    ledger.sql(into("spool.db")).await;
}

fn seed(source: &mut SyslogSpoolSource, c: &CommittedCursor) {
    source.seed_committed_from(
        &c.path,
        c.end_byte,
        c.inode,
        c.observed_size,
        c.content_fingerprint.clone(),
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn measure() {
    let case = std::env::var("SPOOL_START_CASE").unwrap();
    let url = format!("sqlite://{}", dir().join("spool.db").display());
    let store = Arc::new(SqliteStateStore::connect(&url).await.unwrap());
    let mut source = SyslogSpoolSource::new(vec![]);
    // The connection's own caches and the statement's code, before.
    store.committed_cursors(SourceType::Kafka).await.unwrap();

    let stop = Arc::new(AtomicBool::new(false));
    let sampling = {
        let stop = stop.clone();
        std::thread::spawn(move || {
            let mut most = 0;
            while !stop.load(Relaxed) {
                most = most.max(LIVE.load(Relaxed) as i64 + sqlite(false).0);
                std::thread::sleep(Duration::from_micros(200));
            }
            most
        })
    };
    std::thread::sleep(Duration::from_millis(50));
    std::fs::write("/proc/self/clear_refs", "5").unwrap();
    let (rust, c, rss) = (LIVE.load(Relaxed), sqlite(true).0, resident("VmRSS:"));
    PEAK.store(rust, Relaxed);
    let began = Instant::now();
    let mut held = Vec::new();
    let mut seen = 0u32;
    match case.as_str() {
        // Today's read, its answer kept.
        "load" => {
            held = store
                .committed_cursors(SourceType::SyslogSpool)
                .await
                .unwrap()
        }
        // Today's start: the read, then every spool seeded from the answer.
        "load-and-seed" => {
            for cursor in store
                .committed_cursors(SourceType::SyslogSpool)
                .await
                .unwrap()
            {
                seed(&mut source, &cursor);
                seen += 1;
            }
        }
        // The files' read, path by path, on the same rows: nothing kept.
        "walk" => store
            .for_each_committed_path(SourceType::SyslogSpool, &mut |files| {
                seen += files.len() as u32;
                Ok(())
            })
            .await
            .unwrap(),
        "walk-and-seed" => store
            .for_each_committed_path(SourceType::SyslogSpool, &mut |files| {
                seed(&mut source, &files[0]);
                seen += 1;
                Ok(())
            })
            .await
            .unwrap(),
        other => panic!("{other}"),
    }
    let took = began.elapsed();
    let high = resident("VmHWM:") - rss;
    stop.store(true, Relaxed);
    let both = sampling.join().unwrap() - rust as i64 - c;
    let each = |bytes: i64| bytes / i64::from(rows());
    seen += held.len() as u32;
    assert_eq!(seen, rows());
    println!(
        "START {case} {} rows: peak together {} B a row (Rust {} and SQLite {}, each at its own peak), \
         left {} B a row (Rust {}, SQLite {}); resident peak +{} B a row, +{:.1} MB; {:.2} s",
        rows(),
        each(both),
        each(PEAK.load(Relaxed) as i64 - rust as i64),
        each(sqlite(false).1 - c),
        each(LIVE.load(Relaxed) as i64 - rust as i64 + sqlite(false).0 - c),
        each(LIVE.load(Relaxed) as i64 - rust as i64),
        each(sqlite(false).0 - c),
        each(high),
        high as f64 / 1e6,
        took.as_secs_f64(),
    );
    drop((held, source));
}

/// Three rows of one path in the order they are written, as clocks set back
/// left them before v0.12.7: what each read answers for it.
#[tokio::test]
async fn the_two_reads_can_differ() {
    let ledger = support::Ledger::new().await;
    ledger.committed(0, 3).await;
    for (row, inode, hour, end) in [(0, 8, 3, 100), (1, 9, 5, 500), (2, 8, 2, 300)] {
        ledger
            .sql(format!(
                "UPDATE batches SET created_at = '2026-01-01T0{hour}:00:00.000000000+00:00', \
                 progress_end_json = json_set(progress_end_json, '$.path', '/one.log', \
                 '$.inode', {inode}, '$.end_byte', {end}) WHERE batch_id = 'row-0000000{row}'"
            ))
            .await;
    }
    let by_path = ledger.store.committed_cursors(SourceType::File).await;
    let by_file = ledger
        .store
        .committed_cursors_by_file(SourceType::File)
        .await;
    let (by_path, by_file) = (by_path.unwrap(), by_file.unwrap());
    assert_eq!(by_path.len(), 1);
    println!(
        "ANSWER by path: inode {:?} end {}; first by file: inode {:?} end {} (of {})",
        by_path[0].inode,
        by_path[0].end_byte,
        by_file[0].inode,
        by_file[0].end_byte,
        by_file.len(),
    );
}
