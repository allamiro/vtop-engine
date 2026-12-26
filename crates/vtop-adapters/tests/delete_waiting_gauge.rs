//! `vtop_file_delete_waiting_bytes`: what the files whose delete is due have
//! still to be compared with what was archived.
//!
//! One test, in a binary of its own: the gauge is the process's.

use std::path::PathBuf;
use std::time::Duration;

use vtop_adapters::{FileSource, SourceAdapter};
use vtop_core::types::TelemetryFormat;

/// A pass over all files there are, everything it read committed.
async fn pass(files: &mut FileSource) {
    let sources = files.discover_sources().await.unwrap();
    let report = files
        .read_all_batch_candidates(&sources, 1_000_000, 64 << 20, Duration::ZERO)
        .await
        .unwrap();
    let reads = report.outcomes.into_iter().flat_map(|one| one.result);
    let reads: Vec<_> = reads.flatten().filter(|read| !read.is_empty()).collect();
    for read in reads {
        files.commit_progress(&read.progress_end).await.unwrap();
    }
}

#[tokio::test]
async fn the_gauge_goes_back_to_zero_whatever_happens_to_the_files() {
    let gauge = &vtop_core::telemetry::init()
        .unwrap()
        .file_delete_waiting_bytes;
    let text = "a line of some length, to be compared\n".repeat((5 << 20) / 38);
    let read = 1 << 20;
    for end in ["deleted", "removed", "renamed", "written to"] {
        // Not in the directory for temporary files, which can be in memory or on
        // an overlay: a file is compared in one go there.
        let dir = tempfile::tempdir_in(env!("CARGO_TARGET_TMPDIR")).unwrap();
        let paths: [PathBuf; 2] = ["a.log", "b.log"].map(|name| dir.path().join(name));
        let pattern = dir.path().join("*.log").display().to_string();
        let mut files = FileSource::with_mode(vec![pattern], TelemetryFormat::Raw, true, true)
            .with_delete_quiet_period(Duration::ZERO)
            .with_delete_without_open_check(!cfg!(target_os = "linux"));
        // A pass compares one read of one file.
        files.compare_no_more();
        for path in &paths {
            std::fs::write(path, &text).unwrap();
        }
        // The commits compare one read of each.
        pass(&mut files).await;
        assert_eq!(gauge.get(), 0, "{end}: nothing was due before them");
        let whole = 2 * text.len() as i64;
        for reads in 3..5 {
            pass(&mut files).await;
            assert_eq!(gauge.get(), whole - reads * read, "{end}, {reads} reads");
        }
        for path in &paths {
            match end {
                "deleted" => {}
                "removed" => std::fs::remove_file(path).unwrap(),
                "renamed" => std::fs::rename(path, path.with_extension("old")).unwrap(),
                _ => std::fs::write(path, "another text\n").unwrap(),
            }
        }
        // The files that have left are not waited for in the very next pass.
        let has_left = ["removed", "renamed"].contains(&end);
        for _ in 0..if has_left { 1 } else { 12 } {
            pass(&mut files).await;
        }
        assert_eq!(gauge.get(), 0, "{end}");
        assert!(!paths.iter().any(|path| path.exists()), "{end}");
    }
}
