//! The two log lines around the opening of a large range.
//!
//! A range is read and hashed in full before it serves, at a start and at
//! every change of role, and nothing answers for it until then. Without a line
//! an operator sees a range with no leader and a node that does nothing.

use super::range_target;
use std::path::Path;
use std::time::Instant;
use vtop_protocol::RangeIdentity;

/// A range of this size opened in one to three seconds where it was measured
/// (docs/LIVE_CHAOS_VALIDATION.md). A smaller one is not worth two lines at
/// every change of role.
const LARGE_RANGE_BYTES: u64 = 256 * 1024 * 1024;

pub(super) struct LargeOpen<'a> {
    range: &'a RangeIdentity,
    bytes: u64,
    segments: usize,
    since: Instant,
}

/// The files that opening the range reads: how many bytes in how many
/// segments. Only for the log, so what cannot be looked up is left out; the
/// open itself reports it.
fn segment_files(data_dir: &Path) -> (u64, usize) {
    let sizes: Vec<u64> = std::fs::read_dir(data_dir)
        .into_iter()
        .flatten()
        .flatten()
        .filter(|entry| {
            let path = entry.path();
            path.extension()
                .is_some_and(|kind| kind == "segment" || kind == "active")
        })
        .filter_map(|entry| Some(entry.metadata().ok()?.len()))
        .collect();
    (sizes.iter().sum(), sizes.len())
}

/// Say that `data_dir` is about to be opened, if that will take a while.
pub(super) fn begin<'a>(data_dir: &Path, range: &'a RangeIdentity) -> Option<LargeOpen<'a>> {
    let (bytes, segments) = segment_files(data_dir);
    if bytes < LARGE_RANGE_BYTES {
        return None;
    }
    tracing::info!(
        range = %range_target(range),
        bytes,
        segments,
        "opening range {}: reading and checking {} MiB in {segments} segment files. This node \
         does not serve the range until that is done, and the time grows with the size. Another \
         line follows then; nothing needs to be done",
        range_target(range),
        bytes / (1024 * 1024),
    );
    Some(LargeOpen {
        range,
        bytes,
        segments,
        since: Instant::now(),
    })
}

impl LargeOpen<'_> {
    pub(super) fn done(self) {
        let took = self.since.elapsed();
        tracing::info!(
            range = %range_target(self.range),
            bytes = self.bytes,
            segments = self.segments,
            took_ms = took.as_millis() as u64,
            "range {} is open: read and checked {} MiB in {:.1} s",
            range_target(self.range),
            self.bytes / (1024 * 1024),
            took.as_secs_f64(),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::super::stream_wait_tests::capture_logs;
    use super::super::tests::{creation_in, test_range, test_roll};
    use super::super::*;
    use super::LARGE_RANGE_BYTES;
    use crate::config::SegmentFormatConfig;

    #[test]
    fn only_the_opening_of_a_large_range_is_logged_with_its_size_and_time() {
        let dir = tempfile::tempdir().unwrap();
        let range = test_range();
        let open = || {
            let creation = creation_in(SegmentFormatConfig::V2);
            open_range(
                dir.path(),
                Uuid::from_u128(0xD7),
                &range,
                test_roll(),
                creation,
            )
            .map(drop)
        };
        open().unwrap();
        let (opened, logs) = capture_logs(open);
        opened.unwrap();
        assert_eq!(logs, "", "a small range opens without a word");

        // A hole past the commit boundary: large to look at, quick to open.
        let tail = dir
            .path()
            .join(format!("{}.active", vtop_log::segment_stem(0)));
        let file = std::fs::File::options().write(true).open(&tail).unwrap();
        file.set_len(LARGE_RANGE_BYTES).unwrap();
        let (opened, logs) = capture_logs(open);
        opened.unwrap();
        let lines: Vec<serde_json::Value> = logs
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        let [begun, done] = lines.as_slice() else {
            panic!("expected one line before and one after: {logs}");
        };
        for (line, says) in [(begun, "opening range "), (done, " is open: ")] {
            let text = line.to_string();
            assert!(text.contains(says), "{says:?} is not in {text}");
            assert!(text.contains(&range.range_id.to_string()), "{text}");
            assert!(
                text.contains(&format!("\"bytes\":{LARGE_RANGE_BYTES}")),
                "{text}"
            );
            assert!(text.contains("\"segments\":1"), "{text}");
        }
        assert!(done.to_string().contains("\"took_ms\":"), "{done}");
    }

    #[test]
    fn a_large_range_that_does_not_open_is_not_reported_open() {
        let dir = tempfile::tempdir().unwrap();
        let range = test_range();
        let file = std::fs::File::create(
            dir.path()
                .join(format!("{}.segment", vtop_log::segment_stem(0))),
        )
        .unwrap();
        file.set_len(LARGE_RANGE_BYTES).unwrap();
        let (opened, logs) = capture_logs(|| {
            open_range(
                dir.path(),
                Uuid::from_u128(0xD8),
                &range,
                test_roll(),
                creation_in(SegmentFormatConfig::V2),
            )
            .map(drop)
        });
        opened.unwrap_err();
        assert!(logs.contains("opening range "), "{logs}");
        assert!(!logs.contains(" is open: "), "{logs}");
    }
}
