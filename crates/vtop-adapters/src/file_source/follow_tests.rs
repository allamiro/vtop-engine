//! A file renamed to a name no source pattern matches is read to its end
//! ([`super::follow`]), line by line and as whole files.

use super::tests::{src, Events};
use super::*;
use std::io::Write;
use std::sync::Mutex;

/// A source over files in a directory of its own, what its passes returned,
/// and what of that is not committed.
pub(super) struct Run {
    pub(super) dir: tempfile::TempDir,
    pub(super) fs: FileSource,
    pub(super) max_records: usize,
    pub(super) reads: Vec<ReadResult>,
    pub(super) lines: Vec<String>,
}

pub(super) fn lines_of(read: &ReadResult) -> Vec<String> {
    let text = read.records.iter().map(|r| String::from_utf8_lossy(r));
    // A whole file is one record.
    text.flat_map(|text| text.lines().map(str::to_owned).collect::<Vec<_>>())
        .collect()
}

fn range(marker: &ProgressMarker) -> (String, Option<u64>, u64, u64) {
    let ProgressMarker::File {
        path,
        inode,
        start_byte,
        end_byte,
        ..
    } = marker
    else {
        panic!("a file marker");
    };
    (path.clone(), *inode, *start_byte, *end_byte)
}

pub(super) fn append(path: &str, text: &str) {
    let mut options = std::fs::OpenOptions::new();
    let mut file = options.create(true).append(true).open(path).unwrap();
    file.write_all(text.as_bytes()).unwrap();
}

pub(super) fn inode_at(path: &str) -> u64 {
    inode_of(&std::fs::metadata(path).unwrap()).unwrap()
}

impl Run {
    pub(super) fn new(whole: bool, patterns: &[&str]) -> Self {
        Self::with(whole, patterns, false)
    }

    pub(super) fn with(whole: bool, patterns: &[&str], delete: bool) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let patterns = patterns
            .iter()
            .map(|pattern| dir.path().join(pattern).display().to_string())
            .collect();
        let fs = FileSource::with_mode(patterns, TelemetryFormat::Raw, delete, whole)
            .with_delete_quiet_period(Duration::ZERO);
        Self {
            dir,
            fs,
            max_records: 100,
            reads: Vec::new(),
            lines: Vec::new(),
        }
    }

    pub(super) fn at(&self, name: &str) -> String {
        self.dir.path().join(name).display().to_string()
    }

    /// One pass as the engine makes it: a discovery, and a read of what it
    /// found. The lines it returned.
    pub(super) async fn pass(&mut self) -> Vec<String> {
        let sources = self.fs.discover_sources().await.unwrap();
        self.pass_over(&sources).await
    }

    pub(super) async fn pass_over(&mut self, sources: &[DiscoveredSource]) -> Vec<String> {
        let report = self
            .fs
            .read_all_batch_candidates(sources, self.max_records, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        let mut got = Vec::new();
        for outcome in report.outcomes {
            let reads = outcome.result.unwrap_or_default();
            for read in reads.into_iter().filter(|read| !read.is_empty()) {
                got.extend(lines_of(&read));
                self.reads.push(read);
            }
        }
        self.lines.extend(got.iter().cloned());
        got
    }

    pub(super) async fn commit(&mut self) {
        for read in std::mem::take(&mut self.reads) {
            self.fs.commit_progress(&read.progress_end).await.unwrap();
        }
    }

    /// Read `text` at `path` and commit it.
    pub(super) async fn archived(&mut self, name: &str, text: &str) {
        std::fs::write(self.at(name), text).unwrap();
        self.pass().await;
        self.commit().await;
        assert_eq!(self.lines, text.lines().collect::<Vec<_>>(), "the control");
    }

    /// Pass and commit until three passes in a row return nothing.
    pub(super) async fn settle(&mut self) {
        let mut idle = 0;
        for _ in 0..100 {
            idle = if self.pass().await.is_empty() {
                idle + 1
            } else {
                0
            };
            self.commit().await;
            if idle == 3 {
                return;
            }
        }
        panic!("the source did not go quiet: {:?}", self.lines);
    }
}

pub(super) const MODES: [(&str, bool); 2] = [("lines", false), ("whole files", true)];

/// The fault: `app.log` is read and committed, gets two more lines, and is
/// renamed to a name no pattern matches; a new `app.log` is started. The two
/// lines were never read. They are, before the new file's, under the path they
/// were written at and with the inode and offsets of the old file.
#[tokio::test]
async fn what_was_not_read_before_a_rename_to_an_unlisted_name_is_read() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        run.archived("app.log", "one\ntwo\n").await;
        let (at, old) = (run.at("app.log"), inode_at(&run.at("app.log")));
        append(&at, "three\nfour\n");
        std::fs::rename(&at, run.at("app.log.1")).unwrap();
        std::fs::write(&at, "fresh\n").unwrap();
        let new = inode_at(&at);

        let mut ranges = Vec::new();
        for _ in 0..4 {
            run.pass().await;
            ranges.extend(run.reads.iter().map(|read| {
                let (_, _, from, _) = range(&read.progress_start);
                let (path, inode, _, end) = range(&read.progress_end);
                (path, inode, from, end)
            }));
            run.commit().await;
        }
        assert_eq!(
            run.lines,
            ["one", "two", "three", "four", "fresh"],
            "{mode}"
        );
        assert_eq!(
            ranges,
            [(at.clone(), Some(old), 8, 19), (at, Some(new), 0, 6)],
            "{mode}"
        );
        assert_eq!(run.fs.take_left_behind(), 0, "{mode}");
        assert!(run.fs.take_refused_rereads().is_empty(), "{mode}");
    }
}

/// The same with the last window read but not committed when the file is
/// renamed, whether its batch is committed before the rest is read or after.
#[tokio::test]
async fn a_window_in_flight_at_the_rename_is_neither_lost_nor_read_twice() {
    for (mode, whole) in MODES {
        for late in [false, true] {
            let case = format!("{mode}, committed late: {late}");
            let mut run = Run::new(whole, &["app.log"]);
            let at = run.at("app.log");
            std::fs::write(&at, "one\ntwo\n").unwrap();
            run.pass().await;
            append(&at, "three\n");
            std::fs::rename(&at, run.at("app.log.1")).unwrap();
            std::fs::write(&at, "fresh\n").unwrap();
            if !late {
                run.commit().await;
            }
            run.pass().await;
            run.pass().await;
            run.settle().await;
            assert_eq!(run.lines, ["one", "two", "three", "fresh"], "{case}");
        }
    }
}

/// With nothing at the path no pattern matches anything. The path stays a
/// source until the file that left it is read to its end.
#[tokio::test]
async fn a_file_renamed_with_nothing_in_its_place_is_read_to_its_end() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        run.archived("app.log", "one\n").await;
        let at = run.at("app.log");
        append(&at, "two\n");
        std::fs::rename(&at, run.at("app.log.1")).unwrap();
        run.settle().await;
        assert_eq!(run.lines, ["one", "two"], "{mode}");
        assert!(
            run.fs.discover_sources().await.unwrap().is_empty(),
            "{mode}: and then it is none"
        );
        std::fs::write(&at, "fresh\n").unwrap();
        run.settle().await;
        assert_eq!(run.lines, ["one", "two", "fresh"], "{mode}");
    }
}

/// `compress` without `delaycompress`: the file is gone before the next pass.
#[tokio::test]
async fn a_file_removed_while_it_is_held_is_read_to_its_end() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        run.archived("app.log", "one\n").await;
        let at = run.at("app.log");
        append(&at, "two\n");
        std::fs::rename(&at, run.at("app.log.1")).unwrap();
        std::fs::write(&at, "fresh\n").unwrap();
        std::fs::remove_file(run.at("app.log.1")).unwrap();
        run.settle().await;
        assert_eq!(run.lines, ["one", "two", "fresh"], "{mode}");
    }
}

/// The descriptor follows the file, whatever it is called next.
#[tokio::test]
async fn a_file_renamed_twice_is_read_to_its_end() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        run.archived("app.log", "one\n").await;
        let at = run.at("app.log");
        append(&at, "two\n");
        std::fs::rename(&at, run.at("app.log.1")).unwrap();
        std::fs::rename(run.at("app.log.1"), run.at("app.log.2")).unwrap();
        std::fs::write(&at, "fresh\n").unwrap();
        run.settle().await;
        assert_eq!(run.lines, ["one", "two", "fresh"], "{mode}");
    }
}

/// A writer goes on writing to the renamed file until it opens the path again,
/// also when nothing was unread at the rename. What it writes is read for as
/// long as the file is looked at, which every new line extends; the new file
/// is read meanwhile. Then the descriptor is closed.
#[tokio::test]
async fn what_is_written_after_the_rename_is_read_until_the_file_stops_growing() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        run.archived("app.log", "one\n").await;
        let (at, rotated) = (run.at("app.log"), run.at("app.log.1"));
        std::fs::rename(&at, &rotated).unwrap();
        std::fs::write(&at, "").unwrap();
        run.pass().await;
        for n in 0..5 {
            append(&rotated, &format!("late {n}\n"));
            append(&at, &format!("fresh {n}\n"));
            run.pass().await;
            run.pass().await;
            run.commit().await;
        }
        run.settle().await;
        let mut got = run.lines.clone();
        got.sort();
        let mut all: Vec<String> = (0..5).map(|n| format!("fresh {n}")).collect();
        all.extend((0..5).map(|n| format!("late {n}")));
        all.push("one".to_owned());
        assert_eq!(got, all, "{mode}");

        assert_eq!(run.fs.rotated.len(), 1, "{mode}: still looked at");
        run.fs.linger = Duration::ZERO;
        run.pass().await;
        assert!(run.fs.rotated.is_empty(), "{mode}: and then let go");
    }
}

/// A renamed file is looked at for a minute after it last grew.
#[test]
fn a_renamed_file_is_looked_at_for_a_minute() {
    let fs = FileSource::new(vec![], TelemetryFormat::Raw, false);
    assert_eq!(fs.linger, Duration::from_secs(60));
}

/// A writer that never opens the path again: the file at the path has every
/// other read from the first end of the old one on.
#[tokio::test]
async fn a_renamed_file_that_never_stops_growing_does_not_keep_the_new_one_waiting() {
    let mut run = Run::new(false, &["app.log"]);
    run.archived("app.log", "one\n").await;
    let (at, rotated) = (run.at("app.log"), run.at("app.log.1"));
    std::fs::rename(&at, &rotated).unwrap();
    std::fs::write(&at, "fresh\n").unwrap();
    for n in 0..6 {
        append(&rotated, &format!("late {n}\n"));
        run.pass().await;
        run.commit().await;
    }
    assert!(run.lines.contains(&"fresh".to_owned()), "{:?}", run.lines);
    assert!(run.lines.contains(&"late 3".to_owned()), "{:?}", run.lines);
}

/// A second and a third rotation while a long rest of the first file is still
/// being read, one line a pass: the file at the path is held from the pass
/// that finds it, so nothing of it is lost either, and the files are read in
/// the order they were written.
#[tokio::test]
async fn files_rotated_while_an_earlier_one_is_read_on_are_read_too() {
    let mut run = Run::new(false, &["app.log"]);
    run.archived("app.log", "a0\n").await;
    run.max_records = 1;
    let at = run.at("app.log");
    append(&at, "a1\na2\na3\na4\na5\na6\n");
    std::fs::rename(&at, run.at("app.log.1")).unwrap();
    std::fs::write(&at, "b1\n").unwrap();
    assert_eq!(run.pass().await, ["a1"]);
    append(&at, "b2\n");
    std::fs::rename(&at, run.at("app.log.2")).unwrap();
    std::fs::write(&at, "").unwrap();
    assert_eq!(run.pass().await, ["a2"]);
    // Empty when the last pass found it.
    append(&at, "c1\nc2\n");
    std::fs::rename(&at, run.at("app.log.3")).unwrap();
    std::fs::write(&at, "d1\n").unwrap();
    run.settle().await;
    assert_eq!(
        run.lines,
        ["a0", "a1", "a2", "a3", "a4", "a5", "a6", "b1", "b2", "c1", "c2", "d1"]
    );
}

/// `logrotate` with `create` leaves an empty file. What is written to it and
/// renamed away before the next pass is read, once a pass has seen it empty.
#[tokio::test]
async fn a_file_seen_empty_is_read_when_it_is_renamed_before_the_next_pass() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        let at = run.at("app.log");
        std::fs::write(&at, "").unwrap();
        run.pass().await;
        append(&at, "one\n");
        std::fs::rename(&at, run.at("app.log.1")).unwrap();
        std::fs::write(&at, "two\n").unwrap();
        run.settle().await;
        assert_eq!(run.lines, ["one", "two"], "{mode}");
    }
}

/// The file is renamed after the pass has looked where it is, and before it
/// opens the path: the read finds the new file. Whether the old one is read
/// on through its descriptor is decided by a listing made after that - under
/// a listed name it is a source, and its lines would be archived twice.
#[tokio::test]
async fn a_rename_between_the_look_and_the_read_loses_nothing_and_repeats_nothing() {
    for (mode, whole) in MODES {
        for pattern in ["app.log", "app.log*"] {
            let case = format!("{mode}, {pattern}");
            let mut run = Run::new(whole, &[pattern]);
            run.archived("app.log", "one\n").await;
            let (at, rotated) = (run.at("app.log"), run.at("app.log.1"));
            append(&at, "two\n");
            let once = Mutex::new(Some((at.clone(), rotated)));
            run.fs.read_delay = Some(Box::new(move |_| {
                if let Some((at, rotated)) = once.lock().unwrap().take() {
                    std::fs::rename(&at, rotated).unwrap();
                    std::fs::write(&at, "fresh\n").unwrap();
                }
                Duration::ZERO
            }));
            run.settle().await;
            let mut got = run.lines.clone();
            got.sort();
            assert_eq!(got, ["fresh", "one", "two"], "{case}");
            assert_eq!(run.fs.take_left_behind(), 0, "{case}");
        }
    }
}

/// A file renamed to a listed name is read there and nowhere else, also one
/// that gets that name only while it is looked at after its end.
#[tokio::test]
async fn a_file_under_a_listed_name_is_read_only_there() {
    for (mode, whole) in MODES {
        for by_way_of in [None, Some("elsewhere")] {
            let case = format!("{mode}, by way of {by_way_of:?}");
            let mut run = Run::new(whole, &["app.log", "old.*"]);
            run.archived("app.log", "one\n").await;
            let at = run.at("app.log");
            append(&at, "two\n");
            let mut from = at.clone();
            if let Some(name) = by_way_of {
                std::fs::rename(&at, run.at(name)).unwrap();
                from = run.at(name);
                run.settle().await;
            }
            std::fs::rename(from, run.at("old.1")).unwrap();
            append(&run.at("old.1"), "three\n");
            std::fs::write(&at, "fresh\n").unwrap();
            run.settle().await;
            let mut got = run.lines.clone();
            got.sort();
            assert_eq!(got, ["fresh", "one", "three", "two"], "{case}");
            assert!(run.fs.rotated.is_empty(), "{case}: let go");
        }
    }
}

/// Without a descriptor there is no way back to the file, and that is said:
/// the inode, and from which byte on lines may be missing. Not for a file a
/// pattern matches under its new name.
#[tokio::test]
async fn a_file_no_descriptor_was_kept_on_is_reported() {
    for (mode, whole) in MODES {
        for (pattern, said) in [("app.log", 1), ("app.log*", 0)] {
            let case = format!("{mode}, {pattern}");
            let mut run = Run::new(whole, &[pattern]);
            run.fs = run.fs.with_hold_limits(0, Duration::from_secs(3600));
            run.archived("app.log", "one\n").await;
            let at = run.at("app.log");
            append(&at, "two\n");
            std::fs::rename(&at, run.at("app.log.1")).unwrap();
            std::fs::write(&at, "fresh\n").unwrap();
            let (events, _guard) = Events::capture();
            run.settle().await;
            assert_eq!(run.fs.take_left_behind(), said, "{case}");
            assert_eq!(
                events.levels("while no descriptor was kept on it"),
                vec![tracing::Level::WARN; said],
                "{case}"
            );
            assert_eq!(run.lines.contains(&"two".to_owned()), said == 0, "{case}");
            assert!(run.lines.contains(&"fresh".to_owned()), "{case}");
        }
    }
}

/// Recovery finds an old range by inode. The descriptor can be gone by
/// the time the replacement is opened, especially when the ledger already
/// covers the failed range. The replacement must not count as a loss.
#[tokio::test]
async fn a_rotated_replay_at_start_does_not_report_the_old_file_as_lost() {
    for (mode, whole) in MODES {
        for already_archived in [false, true] {
            let mut run = Run::new(whole, &["app.log"]);
            run.archived("app.log", "one\n").await;
            let at = run.at("app.log");
            let inode = inode_at(&at);
            append(&at, "two\n");
            assert_eq!(run.pass().await, ["two"]);
            let failed = run.reads.remove(0);
            let start = failed.progress_start;
            let end = failed.progress_end;
            // Lose the old process's descriptors before recovery.
            run.fs = FileSource::with_mode(vec![at.clone()], TelemetryFormat::Raw, false, whole);
            std::fs::rename(&at, run.at("app.log.1")).unwrap();
            std::fs::write(&at, "fresh\n").unwrap();
            let archived: &[u8] = if already_archived {
                b"one\ntwo\n"
            } else {
                b"one\n"
            };
            let floor = archived.len() as u64;
            run.fs.seed_committed_from(
                &at,
                floor,
                Some(inode),
                Some(floor),
                ContentFingerprint::of(archived),
                ContentFingerprint::of_tail(archived),
            );
            run.fs.replay_from_marker(&start).await.unwrap();
            run.fs.raise_rotated_replay_floor(
                &at,
                &[(
                    ArchivedEnd {
                        inode: Some(inode),
                        end_byte: floor,
                        content: ContentFingerprint::of(archived),
                        tail: ContentFingerprint::of_tail(archived),
                    },
                    None,
                )],
            );
            if !already_archived {
                assert_eq!(
                    run.fs.bound_replays(&[ReplayRange { start, end }]),
                    [!whole]
                );
            }
            run.fs.report_left_behind();
            assert_eq!(run.fs.take_left_behind(), 0, "{mode}: at start");
            run.lines.clear();
            run.settle().await;
            let expected = if already_archived {
                vec!["fresh"]
            } else {
                vec!["two", "fresh"]
            };
            assert_eq!(run.lines, expected, "{mode}");
            assert_eq!(run.fs.take_left_behind(), 0, "{mode}: after replay");
        }
    }
}

/// The same for a file whose first range failed: no committed row names it, so
/// the cursor knows of no file until that range is committed, which can come
/// before the first read of the path.
#[tokio::test]
async fn a_first_range_read_again_at_a_start_does_not_report_its_file_as_lost() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        let at = run.at("app.log");
        append(&at, "one\n");
        assert_eq!(run.pass().await, ["one"]);
        let failed = run.reads.remove(0).progress_start;
        run.fs = FileSource::with_mode(vec![at.clone()], TelemetryFormat::Raw, false, whole);
        std::fs::rename(&at, run.at("app.log.1")).unwrap();
        append(&at, "fresh\n");
        run.fs.replay_from_marker(&failed).await.unwrap();
        assert_eq!(run.fs.read_position(&failed), Some(0), "{mode}");
        run.fs.report_left_behind();
        run.lines.clear();
        run.settle().await;
        assert_eq!(run.lines, ["one", "fresh"], "{mode}");
        assert_eq!(run.fs.take_left_behind(), 0, "{mode}");
    }
}

/// A replacement can itself be another listed file. The previous pass's
/// cursor index may predate the first read of that file.
#[tokio::test]
async fn a_replacement_held_during_a_drain_uses_the_current_cursors() {
    let mut run = Run::new(false, &["*.log"]);
    let (a, b) = (run.at("a.log"), run.at("b.log"));
    std::fs::write(&a, "a1\n").unwrap();
    std::fs::write(&b, "b1\n").unwrap();
    assert_eq!(run.pass().await, ["a1", "b1"]);
    run.commit().await;
    run.fs.holders = Some(Default::default());
    append(&a, "a2\n");
    std::fs::rename(&a, run.at("a.old")).unwrap();
    std::fs::rename(&b, &a).unwrap();
    append(&a, "b2\n");
    std::fs::write(&b, "fresh\n").unwrap();
    run.settle().await;
    run.lines.sort();
    assert_eq!(run.lines, ["a1", "a2", "b1", "b2", "fresh"]);
    assert_eq!(run.fs.take_left_behind(), 0);
}

/// A batch of the rest fails after its file was renamed and more was written
/// to it: the window read again ends where the failed one did, so its object
/// is the same one, and the lines after it are read next.
#[tokio::test]
async fn a_failed_batch_of_the_rest_is_read_again_to_the_same_offsets() {
    let mut run = Run::new(false, &["app.log"]);
    run.archived("app.log", "one\n").await;
    let (at, rotated) = (run.at("app.log"), run.at("app.log.1"));
    append(&at, "two\nthree\n");
    std::fs::rename(&at, &rotated).unwrap();
    std::fs::write(&at, "fresh\n").unwrap();
    assert_eq!(run.pass().await, ["two", "three"]);
    let failed = run.reads.remove(0);
    let (start, end) = (failed.progress_start, failed.progress_end);
    append(&rotated, "four\n");
    run.fs.replay_from_marker(&start).await.unwrap();
    let as_cut = ReplayRange {
        start: start.clone(),
        end: end.clone(),
    };
    assert_eq!(run.fs.bound_replays(&[as_cut]), [true]);

    run.lines.clear();
    run.pass().await;
    let again = &run.reads[0];
    assert_eq!(range(&again.progress_start), range(&start));
    assert_eq!(range(&again.progress_end), range(&end));
    assert!(run.fs.take_refused_cuts().is_empty());
    run.settle().await;
    assert_eq!(run.lines, ["two", "three", "four", "fresh"]);
}

/// "Could not find out" is not "gone": the read of the rest fails for a while.
/// The descriptor is kept, the file at the path is read in between, no range
/// is counted as refused, and the rest is read once it can be.
#[tokio::test]
async fn a_rest_that_cannot_be_read_for_a_while_is_read_later() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        run.archived("app.log", "one\n").await;
        let at = run.at("app.log");
        append(&at, "two\n");
        std::fs::rename(&at, run.at("app.log.1")).unwrap();
        std::fs::write(&at, "fresh\n").unwrap();
        // A descriptor whose reads fail: one on a directory.
        let broken = std::fs::File::open(run.dir.path()).unwrap();
        run.fs.follow_departures().await;
        let good = std::mem::replace(&mut run.fs.rotated[0].held.file, broken);
        for _ in 0..4 {
            run.pass().await;
        }
        assert_eq!(run.lines, ["one", "fresh"], "{mode}");
        run.fs.rotated[0].held.file = good;
        run.settle().await;
        assert_eq!(run.lines, ["one", "fresh", "two"], "{mode}");
        assert!(run.fs.take_refused_rereads().is_empty(), "{mode}");
        assert_eq!(run.fs.take_left_behind(), 0, "{mode}");
    }
}

/// A rest that can never be read is given up, and said with how much it is:
/// a whole file whose rest is over `max_bytes`, and a file cut short. The file
/// at the path is read all the same.
#[tokio::test]
async fn a_rest_that_can_never_be_read_is_reported_and_given_up() {
    for (mode, whole) in [("a rest over max_bytes", true), ("cut short", false)] {
        let mut run = Run::new(whole, &["app.log"]);
        run.archived("app.log", "one\n").await;
        let (at, rotated) = (run.at("app.log"), run.at("app.log.1"));
        append(&at, &"x".repeat((1 << 20) + 1));
        append(&at, "\n");
        std::fs::rename(&at, &rotated).unwrap();
        std::fs::write(&at, "fresh\n").unwrap();
        if !whole {
            run.fs.follow_departures().await;
            let file = std::fs::File::options().write(true).open(&rotated);
            file.unwrap().set_len(2).unwrap();
        }
        let (events, _guard) = Events::capture();
        run.settle().await;
        assert_eq!(run.lines, ["one", "fresh"], "{mode}");
        assert_eq!(run.fs.take_left_behind(), 1, "{mode}");
        assert_eq!(
            events.levels("it is not archived. Look for the file"),
            [tracing::Level::ERROR],
            "{mode}"
        );
        assert!(run.fs.take_refused_rereads().is_empty(), "{mode}");
        assert!(run.fs.rotated.is_empty(), "{mode}");
    }
}

/// A last line without a newline is never archived. It is read once, not in
/// every pass, and said when the file is let go.
#[tokio::test]
async fn a_last_line_without_a_newline_is_said_when_the_file_is_let_go() {
    let mut run = Run::new(false, &["app.log"]);
    run.archived("app.log", "one\n").await;
    let (at, rotated) = (run.at("app.log"), run.at("app.log.1"));
    append(&at, "two\nhal");
    std::fs::rename(&at, &rotated).unwrap();
    std::fs::write(&at, "fresh\n").unwrap();
    run.settle().await;
    assert_eq!(run.lines, ["one", "two", "fresh"]);
    assert!(
        run.fs.discover_sources().await.unwrap().len() == 1 && !run.fs.rotated[0].replaying(),
        "nothing to read"
    );
    append(&rotated, "f\nunfin");
    run.settle().await;
    assert_eq!(run.lines, ["one", "two", "fresh", "half"]);
    let (events, _guard) = Events::capture();
    run.fs.linger = Duration::ZERO;
    run.pass().await;
    assert_eq!(
        events.levels("ends in 5 bytes without a newline"),
        [tracing::Level::WARN]
    );
    assert!(run.fs.rotated.is_empty());
}

/// Many files renamed at once: their rests take turns within the bound of a
/// pass, as any other read, and are all read.
#[tokio::test]
async fn the_rests_of_many_files_stay_within_the_bound_of_a_pass() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["*.log"]);
        for n in 0..6 {
            std::fs::write(run.at(&format!("{n}.log")), format!("{n} a\n")).unwrap();
        }
        run.pass().await;
        run.commit().await;
        for n in 0..6 {
            let at = run.at(&format!("{n}.log"));
            append(&at, &format!("{n} b\n"));
            std::fs::rename(&at, format!("{at}.1")).unwrap();
            std::fs::write(&at, format!("{n} c\n")).unwrap();
        }
        for pass in 0..12 {
            let limit = PassLimit {
                files: 2,
                bytes: usize::MAX,
            };
            run.fs.limit_next_pass(Some(limit), Default::default());
            let got = run.pass().await;
            assert!(got.len() <= 2, "{mode}, pass {pass}: {got:?}");
            run.commit().await;
        }
        let mut got = run.lines.clone();
        got.sort();
        let all: Vec<String> = (0..6)
            .flat_map(|n| ["a", "b", "c"].map(|of| format!("{n} {of}")))
            .collect();
        assert_eq!(got, all, "{mode}");
    }
}

/// At the limit, a descriptor kept only in case its file is renamed gives way
/// to one a range is not committed of, the longest without a new line first,
/// and never the other way round.
#[tokio::test]
async fn a_descriptor_kept_for_a_rename_gives_way_to_one_with_a_range_in_flight() {
    let mut run = Run::new(false, &["*.log"]);
    run.fs = run.fs.with_hold_limits(3, Duration::from_secs(3600));
    for name in ["idle.log", "live.log"] {
        std::fs::write(run.at(name), "1\n").unwrap();
        run.pass().await;
        run.commit().await;
    }
    std::fs::write(run.at("busy.log"), "1\n").unwrap();
    run.pass().await;
    let held = |run: &Run| {
        let mut names: Vec<String> = run.fs.held.keys().cloned().collect();
        names.sort();
        names
    };
    assert_eq!(
        held(&run),
        ["busy.log", "idle.log", "live.log"].map(|name| run.at(name)),
        "the control"
    );
    append(&run.at("live.log"), "2\n");
    run.pass().await;
    run.reads.retain(|read| {
        let (path, ..) = range(&read.progress_end);
        path.ends_with("busy.log")
    });
    let live = run.at("live.log");
    run.fs.held.get_mut(&live).unwrap().committed = 4;
    for name in ["n1.log", "n2.log", "n3.log"] {
        std::fs::write(run.at(name), "1\n").unwrap();
        run.pass().await;
        assert!(held(&run).contains(&run.at("busy.log")), "in flight");
        assert!(run.fs.held.len() + run.fs.rotated.len() <= 3);
    }
    assert!(!held(&run).contains(&run.at("idle.log")));
}

/// When the only spare is still being checked, a productive read must
/// not lose its place because it finished sooner than the idle read.
#[tokio::test]
async fn a_busy_pass_waits_for_the_only_spare_descriptor() {
    let mut run = Run::new(false, &["*.log"]);
    run.fs = run.fs.with_hold_limits(1, Duration::from_secs(3600));
    run.archived("a.log", "old\n").await;
    run.fs.read_delay = Some(Box::new(|path| {
        if path.ends_with("a.log") {
            Duration::from_millis(10)
        } else {
            Duration::ZERO
        }
    }));
    let at = run.at("b.log");
    std::fs::write(&at, "busy\n").unwrap();
    assert_eq!(run.pass().await, ["busy"]);
    assert_eq!(run.fs.held.len(), 1);
    assert!(run.fs.held[&at].outstanding());
    std::fs::remove_file(&at).unwrap();
    let failed = run.reads.remove(0);
    run.fs
        .replay_from_marker(&failed.progress_start)
        .await
        .unwrap();
    assert_eq!(run.pass().await, ["busy"]);
}

/// A file that has just been renamed with lines unread is not the one that
/// gives way.
#[tokio::test]
async fn a_file_renamed_with_lines_unread_does_not_give_way() {
    let mut run = Run::new(false, &["*.log"]);
    run.fs = run.fs.with_hold_limits(2, Duration::from_secs(3600));
    for name in ["a.log", "b.log"] {
        std::fs::write(run.at(name), "1\n").unwrap();
        run.pass().await;
        run.commit().await;
    }
    append(&run.at("a.log"), "2\n");
    std::fs::rename(run.at("a.log"), run.at("a.gone")).unwrap();
    assert!(run.fs.close_one(&Default::default(), false));
    let held: Vec<&String> = run.fs.held.keys().collect();
    assert_eq!(held, [&run.at("a.log")], "b.log had nothing unread");
    assert!(
        !run.fs.close_one(&Default::default(), false),
        "and it is the only one left"
    );
}

/// `delete_after_commit` proves with a lease that nobody has the file open,
/// and our own descriptors count: also the one kept under another name of the
/// file, whichever of the names the delete is of.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_descriptor_kept_for_a_rename_does_not_stop_the_delete_of_its_file() {
    for (mode, whole) in MODES {
        for held_under in ["both", "a.log", "b.log"] {
            let case = format!("{mode}, held under {held_under}");
            let mut run = Run::with(whole, &["*.log"], true);
            run.fs = run.fs.with_delete_quiet_period(Duration::from_millis(50));
            let (a, b) = (run.at("a.log"), run.at("b.log"));
            std::fs::write(&a, "one\n").unwrap();
            std::fs::hard_link(&a, &b).unwrap();
            run.pass().await;
            run.commit().await;
            assert_eq!(run.fs.held.len(), 2, "{case}: held under both names");
            if held_under != "both" {
                let other = run.at(held_under);
                run.fs.held.retain(|path, _| *path == other);
            }
            std::thread::sleep(Duration::from_millis(100));
            run.pass_over(&[src(&a)]).await;
            assert!(!Path::new(&a).exists(), "{case}: {:?}", run.fs.notices);
            assert!(!run.fs.held.contains_key(&a), "{case}: closed with it");
        }
    }
}

/// `delete_after_commit` never deletes a file that was renamed to a name that
/// is no source, though it is read to its end.
#[tokio::test]
async fn a_file_renamed_to_an_unlisted_name_is_read_and_not_deleted() {
    for (mode, whole) in MODES {
        let mut run = Run::with(whole, &["app.log"], true);
        run.fs.delete_quiet = Duration::from_secs(3600);
        run.archived("app.log", "one\n").await;
        let (at, rotated) = (run.at("app.log"), run.at("app.log.1"));
        append(&at, "two\n");
        std::fs::rename(&at, &rotated).unwrap();
        std::fs::write(&at, "fresh\n").unwrap();
        run.fs.delete_quiet = Duration::ZERO;
        run.settle().await;
        assert_eq!(run.lines, ["one", "two", "fresh"], "{mode}");
        assert!(Path::new(&rotated).exists(), "{mode}");
    }
}

/// Windows of the renamed file and of the new one can have the same offsets.
/// A commit of the first is not taken for one of the second: that would lose
/// the record of the second's, whose commit would then move the read position
/// back.
#[tokio::test]
async fn a_commit_of_the_renamed_file_is_not_one_of_the_file_at_the_path() {
    let mut run = Run::new(false, &["app.log"]);
    let at = run.at("app.log");
    std::fs::write(&at, "").unwrap();
    run.pass().await;
    append(&at, "old\n");
    std::fs::rename(&at, run.at("app.log.1")).unwrap();
    std::fs::write(&at, "new\n").unwrap();
    for _ in 0..10 {
        if run.reads.len() < 2 {
            run.pass().await;
        }
    }
    append(&at, "more\n");
    run.pass().await;
    assert_eq!(run.lines, ["old", "new", "more"]);
    let ends: Vec<ProgressMarker> = run.reads.drain(..).map(|r| r.progress_end).collect();
    assert_eq!(range(&ends[0]).3, range(&ends[1]).3, "the same offsets");
    run.fs.commit_progress(&ends[0]).await.unwrap();
    run.fs.commit_progress(&ends[1]).await.unwrap();
    assert_eq!(run.pass().await, Vec::<String>::new(), "nothing twice");
}

/// A file that waited for its turn in a bounded pass and was renamed is not
/// reported as lost when its descriptor is kept: it is read.
#[tokio::test]
async fn a_held_file_renamed_while_it_waits_for_its_turn_is_read_and_not_reported() {
    let mut run = Run::new(false, &["*.log"]);
    for name in ["a.log", "b.log"] {
        std::fs::write(run.at(name), "1\n").unwrap();
    }
    run.pass().await;
    run.commit().await;
    for name in ["a.log", "b.log"] {
        append(&run.at(name), "2\n");
    }
    let one = PassLimit {
        files: 1,
        bytes: usize::MAX,
    };
    run.fs.limit_next_pass(Some(one), Default::default());
    assert_eq!(run.pass().await, ["2"]);
    assert_eq!(run.fs.waiting, 1, "b.log waits");
    std::fs::rename(run.at("b.log"), run.at("b.gone")).unwrap();
    std::fs::write(run.at("b.log"), "3\n").unwrap();
    run.settle().await;
    assert_eq!(run.lines, ["1", "1", "2", "2", "3"]);
    assert_eq!(run.fs.take_lost_while_left(), LostWhileLeft::default());
}

/// What a start says of a file that is not where it was archived. `rows` is
/// what is archived of it, `size` how long it was then.
async fn said_at_start(
    pattern: &str,
    archived: usize,
    text: &str,
    change: impl FnOnce(&str),
) -> (Vec<(tracing::Level, String)>, usize, Vec<String>) {
    let mut run = Run::new(false, &[pattern]);
    let at = run.at("app.log");
    std::fs::write(&at, text).unwrap();
    let bytes = text.as_bytes();
    run.fs.seed_committed_from(
        &at,
        archived as u64,
        Some(inode_at(&at)),
        Some(bytes.len() as u64),
        ContentFingerprint::of(bytes),
        ContentFingerprint::of_tail(&bytes[..archived]),
    );
    change(&at);
    let (events, _guard) = Events::capture();
    run.fs.report_left_behind();
    let count = run.fs.take_left_behind();
    let said: Vec<(tracing::Level, String)> = events
        .all()
        .into_iter()
        .filter(|(level, _)| *level <= tracing::Level::WARN)
        .collect();
    run.settle().await;
    assert_eq!(
        run.fs.take_left_behind(),
        0,
        "nothing said again by the first read"
    );
    (said, count, run.lines)
}

/// At a start no descriptor is left. A file that was renamed to an unlisted
/// name since is looked for, and what is not archived of it is said and not
/// read.
#[tokio::test]
async fn a_start_says_what_is_not_archived_of_a_file_renamed_while_stopped() {
    let rename = |at: &str| {
        std::fs::rename(at, format!("{at}.1")).unwrap();
        std::fs::write(at, "fresh\n").unwrap();
    };
    let (said, count, lines) = said_at_start("app.log", 4, "one\ntwo\n", rename).await;
    assert_eq!((said.len(), count), (1, 1), "{said:?}");
    assert!(said[0].1.contains("4 bytes of "), "{said:?}");
    assert!(said[0].1.contains("app.log.1 are not archived"), "{said:?}");
    assert_eq!(lines, ["fresh"], "it is not read");

    // Lines written after the last read are counted too.
    let (said, ..) = said_at_start("app.log", 8, "one\ntwo\n", |at| {
        append(at, "three\n");
        rename(at);
    })
    .await;
    assert!(said[0].1.contains("6 bytes of "), "{said:?}");

    // All of it is archived: nothing to say.
    let (said, count, _) = said_at_start("app.log", 8, "one\ntwo\n", rename).await;
    assert_eq!((said.len(), count), (0, 0), "{said:?}");

    // A pattern matches its new name: it is read there.
    let (said, count, _) = said_at_start("app.log*", 4, "one\ntwo\n", rename).await;
    assert_eq!((said.len(), count), (0, 0), "{said:?}");
}

/// A crash can leave the last batch of a file VERIFIED and not committed, and
/// the file renamed. Recovery commits it from the ledger, with nothing to read
/// again: those bytes are archived, and the start must not ask for them to be
/// copied and archived twice. What lies above that batch, or below it with no
/// batch of its own, is still said.
#[tokio::test]
async fn a_start_counts_what_recovery_committed_of_a_file_renamed_since() {
    for (mode, whole) in MODES {
        // What is archived before the batch, what is written after it, and
        // the bytes that are not archived then.
        for (floor, later, unarchived) in [("one\n", "", 0), ("one\n", "four\n", 5), ("", "", 4)] {
            let mut run = Run::new(whole, &["app.log"]);
            run.archived("app.log", "one\n").await;
            let at = run.at("app.log");
            let inode = inode_at(&at);
            append(&at, "two\n");
            assert_eq!(run.pass().await, ["two"]);
            let verified = run.reads.remove(0).progress_end;
            assert_eq!(
                range(&verified).2,
                4,
                "{mode}: the batch starts after \"one\""
            );
            append(&at, later);

            // The next process: the ledger's committed rows, then recovery.
            run.fs = FileSource::with_mode(vec![at.clone()], TelemetryFormat::Raw, false, whole);
            std::fs::rename(&at, run.at("app.log.1")).unwrap();
            std::fs::write(&at, "fresh\n").unwrap();
            run.fs.seed_committed_from(
                &at,
                floor.len() as u64,
                Some(inode),
                Some(4),
                ContentFingerprint::of(b"one\n"),
                ContentFingerprint::of_tail(floor.as_bytes()),
            );
            run.fs.commit_progress(&verified).await.unwrap();

            let (events, _guard) = Events::capture();
            run.fs.report_left_behind();
            let said: Vec<String> = events
                .all()
                .into_iter()
                .filter(|(level, _)| *level <= tracing::Level::WARN)
                .map(|(_, message)| message)
                .collect();
            let case = format!("{mode}, {floor:?} then {later:?}: {said:?}");
            assert_eq!(run.fs.take_left_behind(), said.len(), "{case}");
            if unarchived == 0 {
                assert!(said.is_empty(), "{case}");
            } else {
                assert_eq!(said.len(), 1, "{case}");
                if !floor.is_empty() {
                    assert!(
                        said[0].contains(&format!("{unarchived} bytes of ")),
                        "{case}"
                    );
                    assert!(said[0].contains("up to byte 8"), "{case}");
                }
            }
            run.lines.clear();
            run.settle().await;
            assert_eq!(run.lines, ["fresh"], "{case}");
            assert_eq!(run.fs.take_left_behind(), 0, "{case}: said once");
        }
    }
}

/// The batch recovery committed was the first of its file: no committed row
/// told the start of the file, and what was written after the batch is said.
#[tokio::test]
async fn a_start_counts_a_first_batch_recovery_committed_of_a_file_renamed_since() {
    for (mode, whole) in MODES {
        for (later, unarchived) in [("", 0), ("two\n", 4)] {
            let mut run = Run::new(whole, &["app.log"]);
            let at = run.at("app.log");
            std::fs::write(&at, "one\n").unwrap();
            assert_eq!(run.pass().await, ["one"]);
            let verified = run.reads.remove(0).progress_end;
            append(&at, later);
            run.fs = FileSource::with_mode(vec![at.clone()], TelemetryFormat::Raw, false, whole);
            std::fs::rename(&at, run.at("app.log.1")).unwrap();
            std::fs::write(&at, "fresh\n").unwrap();
            run.fs.commit_progress(&verified).await.unwrap();

            let (events, _guard) = Events::capture();
            run.fs.report_left_behind();
            let said = events
                .all()
                .into_iter()
                .filter(|(_, message)| message.contains("app.log.1 are not archived"))
                .filter(|(_, message)| message.contains(&format!("{unarchived} bytes of ")))
                .count();
            let expected = usize::from(unarchived > 0);
            assert_eq!(said, expected, "{mode}, {later:?}");
            assert_eq!(run.fs.take_left_behind(), expected, "{mode}, {later:?}");
            run.lines.clear();
            run.settle().await;
            assert_eq!(run.lines, ["fresh"], "{mode}, {later:?}");
        }
    }
}

/// The same commit when the batch's own inode is still at the path, cut back to
/// what was archived before the batch and written on differently: the position
/// is not moved, so nothing of the new content is skipped, and what was
/// archived before is not archived again.
#[tokio::test]
async fn a_recovered_commit_does_not_move_past_a_rewrite_of_the_same_file() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        run.archived("app.log", "one\n").await;
        let at = run.at("app.log");
        let inode = inode_at(&at);
        append(&at, "two\n");
        assert_eq!(run.pass().await, ["two"]);
        let verified = run.reads.remove(0).progress_end;
        run.fs = FileSource::with_mode(vec![at.clone()], TelemetryFormat::Raw, false, whole);
        std::fs::write(&at, "one\nNEW\nthree\n").unwrap();
        assert_eq!(inode_at(&at), inode);
        run.fs.seed_committed_from(
            &at,
            4,
            Some(inode),
            Some(4),
            ContentFingerprint::of(b"one\n"),
            ContentFingerprint::of_tail(b"one\n"),
        );
        run.fs.commit_progress(&verified).await.unwrap();
        run.fs.report_left_behind();
        run.lines.clear();
        run.settle().await;
        assert_eq!(run.lines, ["NEW", "three"], "{mode}");
    }
}

/// A file that cannot be found is said so when another is at its path, or
/// when it was seen longer than what is archived of it. One that is gone with
/// its path and was archived whole was cleaned up.
#[tokio::test]
async fn a_start_says_which_file_it_cannot_find() {
    let compress = |at: &str| {
        // Another inode for the new file, whatever the filesystem reuses.
        std::fs::write(format!("{at}.new"), "fresh\n").unwrap();
        std::fs::remove_file(at).unwrap();
        std::fs::rename(format!("{at}.new"), at).unwrap();
    };
    let (said, count, _) = said_at_start("app.log", 8, "one\ntwo\n", compress).await;
    assert_eq!((said.len(), count), (1, 1), "{said:?}");
    assert!(said[0].1.contains("cannot be found"), "{said:?}");
    assert!(said[0].1.contains("after byte 8 is not in"), "{said:?}");
    assert!(!said[0].1.contains("at least"), "{said:?}");

    let (said, ..) = said_at_start("app.log", 4, "one\ntwo\n", compress).await;
    assert!(said[0].1.contains("at least 8 bytes"), "{said:?}");

    let remove = |at: &str| std::fs::remove_file(at).unwrap();
    let (said, count, _) = said_at_start("app.log", 8, "one\ntwo\n", remove).await;
    assert_eq!((said.len(), count), (0, 0), "{said:?}");
    // With nothing at the path a gap this small is a last line without a
    // newline, unless there is evidence against it: see
    // `a_last_line_without_a_newline_is_no_warning_at_every_start`.
    let (said, count, _) = said_at_start("app.log", 4, "one\ntwo\n", remove).await;
    assert_eq!((said.len(), count), (0, 0), "{said:?}");
}

/// A file with the inode of the archived one is not that file unless it has
/// its first page and the page below its archived end.
#[tokio::test]
async fn a_start_does_not_take_another_file_with_the_same_inode_for_the_archived_one() {
    let (said, ..) = said_at_start("app.log", 4, "one\ntwo\n", |at| {
        std::fs::rename(at, format!("{at}.1")).unwrap();
        // The same file, other content.
        std::fs::write(format!("{at}.1"), "other\nlines\n").unwrap();
        std::fs::write(at, "fresh\n").unwrap();
    })
    .await;
    assert_eq!(said.len(), 1, "{said:?}");
    assert!(said[0].1.contains("cannot be found"), "{said:?}");
}

/// The file source itself, one file at a time ([`SourceAdapter::
/// read_batch_candidates`]), does the same.
#[tokio::test]
async fn a_read_of_one_source_finishes_a_renamed_file_too() {
    let mut run = Run::new(false, &["app.log"]);
    let at = run.at("app.log");
    std::fs::write(&at, "one\n").unwrap();
    let mut got = Vec::new();
    for n in 0..4 {
        let source = src(&at);
        let reads = run
            .fs
            .read_batch_candidates(&source, 100, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        for read in reads {
            got.extend(lines_of(&read));
            run.fs.commit_progress(&read.progress_end).await.unwrap();
        }
        if n == 0 {
            append(&at, "two\n");
            std::fs::rename(&at, run.at("app.log.1")).unwrap();
            std::fs::write(&at, "fresh\n").unwrap();
        }
    }
    assert_eq!(got, ["one", "two", "fresh"]);
}

/// A file is read to its end and let go, and only then a new one appears at
/// the path. Nothing of the old one was lost, and nothing says so. What was
/// written to it after it was let go is.
#[tokio::test]
async fn a_file_let_go_is_not_said_to_be_lost_when_the_next_one_appears() {
    for (mode, whole) in MODES {
        for (removed, late, said) in [(false, "", 0), (true, "", 0), (false, "late\n", 1)] {
            let case = format!("{mode}, removed: {removed}, then {late:?}");
            let mut run = Run::new(whole, &["app.log"]);
            run.archived("app.log", "one\n").await;
            let (at, rotated) = (run.at("app.log"), run.at("app.log.1"));
            // Made now, so that it is not given the old file's inode number.
            std::fs::write(run.at("next"), "fresh\n").unwrap();
            append(&at, "two\n");
            std::fs::rename(&at, &rotated).unwrap();
            run.fs.follow_departures().await;
            if removed {
                std::fs::remove_file(&rotated).unwrap();
            }
            run.settle().await;
            run.fs.linger = Duration::ZERO;
            run.pass().await;
            assert!(run.fs.rotated.is_empty(), "{case}: let go");
            assert_eq!(run.fs.take_left_behind(), 0, "{case}");

            if !late.is_empty() {
                append(&rotated, late);
            }
            std::fs::rename(run.at("next"), &at).unwrap();
            let (events, _guard) = Events::capture();
            run.settle().await;
            assert_eq!(run.lines, ["one", "two", "fresh"], "{case}");
            assert_eq!(run.fs.take_left_behind(), said, "{case}");
            let kept = events.levels("while no descriptor was kept on it");
            assert_eq!(kept, vec![tracing::Level::WARN; said], "{case}");
            let bytes = events.levels("5 bytes of ");
            assert_eq!(bytes, vec![tracing::Level::WARN; said], "{case}");
        }
    }
}

/// A last line without a newline is said when the file is let go, and not a
/// second time when a new file appears.
#[tokio::test]
async fn a_last_line_said_when_a_file_is_let_go_is_not_said_again() {
    let mut run = Run::new(false, &["app.log"]);
    run.archived("app.log", "one\n").await;
    let at = run.at("app.log");
    append(&at, "hal");
    std::fs::rename(&at, run.at("app.log.1")).unwrap();
    run.settle().await;
    let (events, _guard) = Events::capture();
    run.fs.linger = Duration::ZERO;
    run.pass().await;
    std::fs::write(&at, "fresh\n").unwrap();
    run.settle().await;
    assert_eq!(run.lines, ["one", "fresh"]);
    let said = events.levels("ends in 3 bytes without a newline");
    assert_eq!(said, [tracing::Level::WARN]);
    assert!(events.levels("no descriptor").is_empty());
    assert_eq!(run.fs.take_left_behind(), 0);
}

/// With `delete_after_commit` a file is renamed to a listed name, archived and
/// deleted there. A new file at the first path does not make it a loss.
#[tokio::test]
async fn a_file_deleted_under_its_listed_name_is_not_said_to_be_lost() {
    for (mode, whole) in MODES {
        let mut run = Run::with(whole, &["*.log"], true);
        let (at, listed) = (run.at("a.log"), run.at("b.log"));
        std::fs::write(run.at("next"), "fresh\n").unwrap();
        std::fs::write(&at, "one\n").unwrap();
        assert_eq!(run.pass().await, ["one"], "{mode}");
        // Longer than what the commit covers, so it is not deleted yet.
        append(&at, "two\n");
        run.commit().await;
        std::fs::rename(&at, &listed).unwrap();
        run.settle().await;
        assert!(!Path::new(&listed).exists(), "{mode}: archived and deleted");

        std::fs::rename(run.at("next"), &at).unwrap();
        let (events, _guard) = Events::capture();
        run.settle().await;
        assert!(run.lines.contains(&"fresh".to_owned()), "{mode}");
        assert!(events.levels("no descriptor").is_empty(), "{mode}");
        assert_eq!(run.fs.take_left_behind(), 0, "{mode}");
    }
}

/// A path taken out of the configuration is no source: nothing of it is said,
/// at this start or a later one.
#[tokio::test]
async fn a_start_says_nothing_of_a_path_no_pattern_covers() {
    let rename = |at: &str| {
        std::fs::rename(at, format!("{at}.1")).unwrap();
        std::fs::write(at, "fresh\n").unwrap();
    };
    let remove = |at: &str| std::fs::remove_file(at).unwrap();
    let text = "one\ntwo\n";
    // The controls: covered, both are said.
    let (said, count, _) = said_at_start("a*.log", 4, text, rename).await;
    assert_eq!((said.len(), count), (1, 1), "{said:?}");
    for pattern in ["other.log", "app.log.*", "*/app.log"] {
        let (said, count, _) = said_at_start(pattern, 4, text, rename).await;
        assert_eq!((said.len(), count), (0, 0), "{pattern}: {said:?}");
        let (said, count, _) = said_at_start(pattern, 4, text, remove).await;
        assert_eq!((said.len(), count), (0, 0), "{pattern}: {said:?}");
    }
}

/// Whether a path that need not exist is covered is asked as discovery would
/// match it.
#[test]
fn a_path_is_covered_by_the_patterns_discovery_would_find_it_with() {
    let covered = |pattern: &str, path: &str| follow::covered(&[pattern.to_owned()], path);
    for (pattern, path) in [
        ("/var/log/*.log", "/var/log/app.log"),
        ("./logs/*.log", "logs/app.log"),
        ("logs/*.log", "./logs/app.log"),
        ("/var/**/*.log", "/var/log/a/b/app.log"),
        ("/var/log/app[0-9].log", "/var/log/app1.log"),
        // Discovery says what is wrong with it.
        ("/var/log/[", "/var/log/app.log"),
    ] {
        assert!(covered(pattern, path), "{pattern} {path}");
    }
    for (pattern, path) in [
        ("/var/log/*.log", "/var/log/app.log.1"),
        ("/var/log/*.log", "/var/log/a/app.log"),
        ("/var/*/app.log", "/var/log/a/app.log"),
    ] {
        assert!(!covered(pattern, path), "{pattern} {path}");
    }
    assert!(!follow::covered(&[], "/var/log/app.log"));
}

/// Dated files whose last line has no newline are longer than what is archived
/// of them, for ever, and are removed one day. That is no warning at every
/// start; whole lines that are missing are one.
#[tokio::test]
async fn a_last_line_without_a_newline_is_no_warning_at_every_start() {
    use tracing::Level;
    struct Case {
        name: &'static str,
        whole: bool,
        text: String,
        archived: usize,
        stopped_short: bool,
        /// Its new name; `None` for a file that is removed.
        renamed: Option<&'static str>,
        replaced: bool,
        said: Level,
    }
    let case = |name, text: &str, archived, said| Case {
        name,
        whole: false,
        text: text.to_owned(),
        archived,
        stopped_short: false,
        renamed: None,
        replaced: false,
        said,
    };
    let part = "one\ntwo\npart";
    let long = format!("one\n{}", "x".repeat(64 * 1024 + 1));
    let cases = [
        case("removed", part, 8, Level::INFO),
        Case {
            renamed: Some("gone.1"),
            ..case("renamed", part, 8, Level::INFO)
        },
        Case {
            renamed: Some("gone.1"),
            ..case("renamed with a whole line", part, 4, Level::WARN)
        },
        Case {
            replaced: true,
            ..case("removed and replaced", part, 8, Level::WARN)
        },
        Case {
            stopped_short: true,
            ..case("removed after a full batch", part, 8, Level::WARN)
        },
        Case {
            whole: true,
            ..case("a whole file", part, 8, Level::WARN)
        },
        case("removed with a long rest", &long, 4, Level::WARN),
    ];
    for case in cases {
        let name = case.name;
        let mut run = Run::new(case.whole, &["app*.log"]);
        let at = run.at("app-0101.log");
        std::fs::write(run.at("next"), "fresh\n").unwrap();
        std::fs::write(&at, &case.text).unwrap();
        let bytes = case.text.as_bytes();
        run.fs.seed_committed_from(
            &at,
            case.archived as u64,
            Some(inode_at(&at)),
            Some(bytes.len() as u64),
            ContentFingerprint::of(bytes),
            ContentFingerprint::of_tail(&bytes[..case.archived]),
        );
        if case.stopped_short {
            run.fs.seed_stopped_short(&at);
        }
        match case.renamed {
            Some(to) => std::fs::rename(&at, run.at(to)).unwrap(),
            None => std::fs::remove_file(&at).unwrap(),
        }
        if case.replaced {
            std::fs::rename(run.at("next"), &at).unwrap();
        }
        let (events, _guard) = Events::capture();
        run.fs.report_left_behind();
        assert_eq!(events.levels("archive"), [case.said], "{name}");
        let counted = usize::from(case.said == Level::WARN);
        assert_eq!(run.fs.take_left_behind(), counted, "{name}");
        let last_line = events.levels("a last line without a newline").len();
        assert_eq!(last_line, 1 - counted, "{name}");
    }
}

/// What a message tells the operator to do has to work: a rename to a listed
/// name is read on from where the archive ends, a copy is not. With
/// `delete_after_commit` neither is, and the file is deleted.
#[tokio::test]
async fn a_message_says_to_rename_the_file_and_what_a_copy_costs() {
    for (delete, with) in [
        (false, "reads on from where the archive ends. A copy"),
        (true, "archives it again from its start, and deletes it"),
    ] {
        let mut run = Run::with(false, &["app.log"], delete);
        let at = run.at("app.log");
        let text = "one\ntwo\n";
        std::fs::write(&at, text).unwrap();
        run.fs.seed_committed_from(
            &at,
            4,
            Some(inode_at(&at)),
            Some(8),
            ContentFingerprint::of(text.as_bytes()),
            ContentFingerprint::of_tail(b"one\n"),
        );
        std::fs::rename(&at, run.at("app.log.1")).unwrap();
        std::fs::write(&at, "fresh\n").unwrap();
        let (events, _guard) = Events::capture();
        run.fs.report_left_behind();
        assert_eq!(events.levels(with), [tracing::Level::WARN], "{delete}");
        let how = "rename it, in its filesystem, to a name a pattern matches and no file has";
        assert_eq!(events.levels(how), [tracing::Level::WARN], "{delete}");
        assert!(events.levels("Copy it").is_empty(), "{delete}");
    }
}

/// The next process over the files of `run`: a new source with `patterns`, the
/// ledger's `rows` (each a file's end marker) seeded, and nothing read yet.
fn restarted(run: &mut Run, whole: bool, patterns: &[&str], rows: &[&ProgressMarker]) {
    let patterns = patterns.iter().map(|pattern| run.at(pattern)).collect();
    run.fs = FileSource::with_mode(patterns, TelemetryFormat::Raw, false, whole);
    run.reads.clear();
    run.lines.clear();
    for row in rows {
        let ProgressMarker::File {
            path,
            inode,
            end_byte,
            file_size,
            content_fingerprint,
            tail_fingerprint,
            ctime,
            ..
        } = row
        else {
            panic!("a file marker");
        };
        run.fs.seed_committed_from(
            path,
            *end_byte,
            *inode,
            Some(*file_size),
            content_fingerprint.clone(),
            tail_fingerprint.clone(),
        );
        let ctime = ctime.as_deref().and_then(recorded_ctime);
        run.fs.seed_ctime(path, ctime);
    }
}

/// Read what is at `app.log` as one batch, and give its end marker.
async fn one_batch(run: &mut Run) -> ProgressMarker {
    run.pass().await;
    let mut ends: Vec<ProgressMarker> = run.reads.drain(..).map(|r| r.progress_end).collect();
    assert_eq!(ends.len(), 1, "one read");
    ends.remove(0)
}

/// The first batch of a second file is VERIFIED when the engine is killed; the
/// file grows, is renamed, and a third one takes the path. The ledger's cursor
/// names the first file, or none at all. What is missing of the second is said
/// at this start: once the third has a committed batch, no later start knows
/// of it. Renamed to a listed name while the engine runs, as the message says,
/// it is read on from its archived end.
#[tokio::test]
async fn a_start_says_what_is_missing_of_every_file_recovery_committed_a_batch_of() {
    for (mode, whole) in MODES {
        for in_ledger in [true, false] {
            for batches in [1, 2] {
                let case = format!("{mode}, a committed row: {in_ledger}, {batches} batches");
                let mut run = Run::new(whole, &["app.log"]);
                let at = run.at("app.log");
                std::fs::write(&at, "a1\n").unwrap();
                let first = one_batch(&mut run).await;
                run.fs.commit_progress(&first).await.unwrap();
                std::fs::rename(&at, run.at("app.log.1")).unwrap();
                std::fs::write(&at, "b1\n").unwrap();
                let mut verified = Vec::new();
                run.pass().await;
                for _ in 0..10 {
                    if verified.len() == batches {
                        break;
                    }
                    if !verified.is_empty() {
                        append(&at, "b2\n");
                        run.pass().await;
                    }
                    verified.extend(run.reads.drain(..).map(|read| read.progress_end));
                    if verified.is_empty() {
                        // The first pass can go to the file renamed away.
                        run.pass().await;
                    }
                }
                assert_eq!(verified.len(), batches, "{case}: the control");
                let end = 3 * batches as u64;
                assert_eq!(
                    range(verified.last().unwrap()).3,
                    end,
                    "{case}: the control"
                );
                append(&at, "rest\n");
                std::fs::rename(&at, run.at("app.log.2")).unwrap();
                std::fs::write(&at, "c1\n").unwrap();

                let rows: &[&ProgressMarker] = if in_ledger { &[&first] } else { &[] };
                restarted(&mut run, whole, &["app.log", "old.*"], rows);
                if !in_ledger {
                    run.fs.commit_progress(&first).await.unwrap();
                }
                for marker in &verified {
                    run.fs.commit_progress(marker).await.unwrap();
                }
                let (events, _guard) = Events::capture();
                run.fs.report_left_behind();
                assert_eq!(run.fs.take_left_behind(), 1, "{case}");
                assert_eq!(
                    events.levels("5 bytes of "),
                    [tracing::Level::WARN],
                    "{case}"
                );
                let up_to = events.levels(&format!("up to byte {end}, "));
                assert_eq!(up_to, [tracing::Level::WARN], "{case}");

                run.settle().await;
                assert_eq!(
                    run.lines,
                    ["c1"],
                    "{case}: where reading starts is as it was"
                );
                std::fs::rename(run.at("app.log.2"), run.at("old.2")).unwrap();
                run.settle().await;
                assert_eq!(run.lines, ["c1", "rest"], "{case}: nothing twice");
                assert_eq!(run.fs.take_left_behind(), 0, "{case}: said once");
            }
        }
    }
}

/// The file recovery commits a batch of is the one at the path, and the ledger
/// names the one before it, which holds bytes that were never read. The cursor
/// moves to the new file, and what is missing of the old one is still said.
#[tokio::test]
async fn a_start_says_what_is_missing_of_the_file_a_recovered_commit_replaces() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        let at = run.at("app.log");
        std::fs::write(&at, "a1\n").unwrap();
        let first = one_batch(&mut run).await;
        // Renamed while the engine was stopped, with a line unread.
        append(&at, "rest\n");
        std::fs::rename(&at, run.at("app.log.1")).unwrap();
        std::fs::write(&at, "b1\n").unwrap();
        restarted(&mut run, whole, &["app.log"], &[&first]);
        let second = one_batch(&mut run).await;
        append(&at, "b2\n");

        restarted(&mut run, whole, &["app.log"], &[&first]);
        run.fs.commit_progress(&second).await.unwrap();
        let (events, _guard) = Events::capture();
        run.fs.report_left_behind();
        assert_eq!(run.fs.take_left_behind(), 1, "{mode}");
        assert_eq!(
            events.levels("5 bytes of "),
            [tracing::Level::WARN],
            "{mode}"
        );
        run.settle().await;
        assert_eq!(run.lines, ["b2"], "{mode}");
    }
}

/// A file found again at a start for a failed range is followed as one that
/// left its path under this process: what its writer adds before it opens the
/// path again is read too, each byte once, and what is added after it was let
/// go is said.
#[tokio::test]
async fn a_file_found_again_at_a_start_is_followed() {
    for (mode, whole) in MODES {
        for bounded in [true, false] {
            let case = format!("{mode}, bounded: {bounded}");
            let mut run = Run::new(whole, &["app.log"]);
            run.archived("app.log", "one\n").await;
            let (at, rotated) = (run.at("app.log"), run.at("app.log.1"));
            append(&at, "two\n");
            assert_eq!(run.pass().await, ["two"], "{case}");
            let failed = run.reads.remove(0);
            let seed = failed.progress_start.clone();
            std::fs::write(run.at("next"), "fresh\n").unwrap();
            std::fs::rename(&at, &rotated).unwrap();

            restarted(&mut run, whole, &["app.log"], &[&seed]);
            let (start, end) = (failed.progress_start, failed.progress_end);
            run.fs.replay_from_marker(&start).await.unwrap();
            if bounded {
                run.fs.bound_replays(&[ReplayRange { start, end }]);
            }
            run.fs.report_left_behind();
            let mut ranges = Vec::new();
            for late in ["", "three\n", "four\n"] {
                append(&rotated, late);
                run.pass().await;
                ranges.extend(run.reads.iter().map(|read| {
                    let end = range(&read.progress_end).3;
                    (range(&read.progress_start).2, end)
                }));
                run.settle().await;
            }
            assert_eq!(run.lines, ["two", "three", "four"], "{case}");
            assert_eq!(ranges, [(4, 8), (8, 14), (14, 19)], "{case}");
            assert_eq!(run.fs.take_left_behind(), 0, "{case}");

            run.fs.linger = Duration::ZERO;
            run.pass().await;
            assert!(run.fs.rotated.is_empty(), "{case}: let go");
            append(&rotated, "five\n");
            std::fs::rename(run.at("next"), &at).unwrap();
            let (events, _guard) = Events::capture();
            run.settle().await;
            assert_eq!(run.lines, ["two", "three", "four", "fresh"], "{case}");
            assert_eq!(
                events.levels("5 bytes of "),
                [tracing::Level::WARN],
                "{case}"
            );
            assert_eq!(run.fs.take_left_behind(), 1, "{case}");
        }
    }
}

/// A failed range of a file found again that cannot be read after all counts
/// as a refused rewind, which the engine reports, not as bytes never read.
#[tokio::test]
async fn a_failed_range_of_a_file_found_again_that_cannot_be_read_is_a_refused_one() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        run.archived("app.log", "one\n").await;
        let (at, rotated) = (run.at("app.log"), run.at("app.log.1"));
        append(&at, "two\n");
        assert_eq!(run.pass().await, ["two"], "{mode}");
        let failed = run.reads.remove(0);
        std::fs::rename(&at, &rotated).unwrap();
        let (start, end) = (failed.progress_start, failed.progress_end);
        restarted(&mut run, whole, &["app.log"], &[&start]);
        run.fs.replay_from_marker(&start).await.unwrap();
        run.fs.bound_replays(&[ReplayRange { start, end }]);
        run.fs.report_left_behind();

        let file = std::fs::File::options().write(true).open(&rotated);
        file.unwrap().set_len(2).unwrap();
        run.fs
            .read_batch_candidates(&src(&at), 100, 1 << 20, Duration::ZERO)
            .await
            .expect_err("the range is gone");
        assert_eq!(run.fs.take_refused_rereads(), [at], "{mode}");
        assert_eq!(run.fs.take_left_behind(), 0, "{mode}");
    }
}

/// A failed range that a start cannot hand back is named and counted by the
/// engine. The file it was in is not counted for it a second time, but it is
/// for what is missing besides, known from the failed read alone.
#[tokio::test]
async fn a_range_a_start_cannot_hand_back_is_not_counted_as_left_behind_too() {
    for (mode, whole) in MODES {
        // What becomes of the file, and whether more than the range is missing.
        for change in ["replaced", "removed", "renamed"] {
            for more in [false, true] {
                // A whole file is read to its end at once.
                if whole && more {
                    continue;
                }
                let case = format!("{mode}, {change}, more: {more}");
                let mut run = Run::new(whole, &["app.log"]);
                let at = run.at("app.log");
                std::fs::write(&at, "one\n").unwrap();
                run.pass().await;
                let row = run.reads[0].progress_end.clone();
                run.commit().await;
                run.max_records = 1;
                append(&at, if more { "two\nthree\n" } else { "two\n" });
                assert_eq!(run.pass().await, ["two"], "{case}");
                let failed = run.reads.remove(0);
                let (start, end) = (failed.progress_start, failed.progress_end);
                std::fs::write(run.at("next"), "fresh\n").unwrap();
                match change {
                    "renamed" => std::fs::rename(&at, run.at("app.log.1")).unwrap(),
                    _ => std::fs::remove_file(&at).unwrap(),
                }
                if change != "removed" {
                    std::fs::rename(run.at("next"), &at).unwrap();
                }

                restarted(&mut run, whole, &["app.log"], &[&row]);
                // No descriptor is left for the renamed file.
                run.fs = run.fs.with_hold_limits(0, Duration::from_secs(3600));
                run.fs
                    .replay_from_marker(&start)
                    .await
                    .expect_err("the range is refused");
                run.fs.range_refused(&start, &end);
                let (events, _guard) = Events::capture();
                run.fs.report_left_behind();
                let level = if more {
                    tracing::Level::WARN
                } else {
                    tracing::Level::INFO
                };
                let known = "Of the bytes after byte 4, 4 are named above as not read again, and";
                assert_eq!(events.levels(known), [level], "{case}");
                assert_eq!(run.fs.take_left_behind(), usize::from(more), "{case}");
                run.settle().await;
                assert_eq!(run.fs.take_left_behind(), 0, "{case}: not said again");
            }
        }
    }
}

/// A file that is gone, or was renamed, is archived to byte 4. Of the rest a
/// start knows what the batches it names saw: those that failed, which are not
/// read again, and VERIFIED ones above them, which are not committed. The file
/// is counted when it was longer than what those hold, and the message gives
/// the number of bytes that nothing accounts for.
#[tokio::test]
async fn a_start_counts_what_is_missing_besides_the_ranges_it_names() {
    // Each range with the length its read saw, and whether it is VERIFIED;
    // then what is said, and whether the file is counted.
    type Case = (&'static [(u64, u64, u64, bool)], &'static str, bool);
    let cases: [Case; 7] = [
        // The first batch failed, the second is VERIFIED and saw more.
        (
            &[(4, 8, 8, false), (8, 16, 24, true)],
            "Of the bytes after byte 4, 4 are named above as not read again, 8 are in the \
             archive all the same, in batches that stay VERIFIED and are not committed, and 8 \
             more are not known to be archived",
            true,
        ),
        // It saw no more, as when files are read whole.
        (
            &[(4, 8, 8, false), (8, 16, 16, true)],
            "not committed, and no more of the file is known",
            false,
        ),
        // The one that failed is not next to what is archived: a newer release
        // wrote the batch between.
        (
            &[(8, 12, 30, false)],
            "Of the bytes after byte 4, 4 are named above as not read again, and 22 more are \
             not known to be archived",
            true,
        ),
        // One more failed above the VERIFIED one. It is counted as a range.
        (
            &[(4, 8, 8, false), (8, 16, 24, true), (16, 24, 24, false)],
            "12 are named above as not read again, 8 are in the archive all the same, in \
             batches that stay VERIFIED and are not committed, and no more of the file is known",
            false,
        ),
        // Two attempts at one range.
        (
            &[(4, 8, 8, false), (4, 8, 8, false)],
            "Of the bytes after byte 4, 4 are named above as not read again, and no more of the \
             file is known",
            false,
        ),
        // The decision on the range below the VERIFIED one was not recorded.
        (
            &[(8, 16, 16, true)],
            "Of the bytes after byte 4, 8 are in the archive all the same, in batches that stay \
             VERIFIED and are not committed, and 4 more are not known to be archived",
            true,
        ),
        // Below what is archived, a range says nothing.
        (&[(0, 4, 30, false)], "", false),
    ];
    for (mode, whole) in MODES {
        for change in ["replaced", "removed", "renamed"] {
            for (ranges, says, counted) in cases {
                // Of a file replaced at its path nobody knows what was written
                // to it last.
                if says.is_empty() && change != "removed" {
                    continue;
                }
                let case = format!("{mode}, {change}, {ranges:?}");
                let mut run = Run::new(whole, &["app.log"]);
                let at = run.at("app.log");
                std::fs::write(&at, "one\n").unwrap();
                let row = one_batch(&mut run).await;
                let len = ranges.iter().map(|range| range.2).max().unwrap();
                append(&at, &"more\n".repeat(6)[..len as usize - 4]);
                std::fs::write(run.at("next"), "fresh\n").unwrap();
                match change {
                    "renamed" => std::fs::rename(&at, run.at("app.log.1")).unwrap(),
                    _ => std::fs::remove_file(&at).unwrap(),
                }
                if change != "removed" {
                    std::fs::rename(run.at("next"), &at).unwrap();
                }

                restarted(&mut run, whole, &["app.log"], &[&row]);
                for &(from, to, len, verified) in ranges {
                    let (start, end) = (read_at(&row, from, len), read_at(&row, to, len));
                    if verified {
                        run.fs.range_held_back(&start, &end);
                    } else {
                        run.fs.range_refused(&start, &end);
                    }
                }
                let (events, _guard) = Events::capture();
                run.fs.report_left_behind();
                let said = usize::from(counted);
                assert_eq!(run.fs.take_left_behind(), said, "{case}");
                if says.is_empty() {
                    assert!(events.levels("app.log").is_empty(), "{case}");
                    continue;
                }
                let level = if counted {
                    tracing::Level::WARN
                } else {
                    tracing::Level::INFO
                };
                assert_eq!(events.levels(says), [level], "{case}");
            }
        }
    }
}

/// A file whose only batch waits for the object store is named with what it held
/// above that, and is not taken for archived up to there: under a listed name it
/// is read from its start.
#[tokio::test]
async fn a_file_of_a_batch_that_waits_is_named_and_not_resumed() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        let at = run.at("app.log");
        std::fs::write(&at, "one\n").unwrap();
        let row = one_batch(&mut run).await;
        append(&at, "two\n");
        std::fs::rename(&at, run.at("app.log.1")).unwrap();
        std::fs::write(&at, "fresh\n").unwrap();
        restarted(&mut run, whole, &["app.log"], &[]);
        run.fs
            .range_waits(&read_at(&row, 0, 4), &read_at(&row, 4, 4));
        let (events, _guard) = Events::capture();
        run.fs.report_left_behind();
        let named = events.levels("4 bytes of ");
        assert_eq!(named, [tracing::Level::WARN], "{mode}");
        assert_eq!(run.fs.take_left_behind(), 1, "{mode}");
        assert!(run.fs.departed.is_empty(), "{mode}: taken for archived");
    }
}

/// `marker`, at `byte` of its file when that was `len` bytes long.
fn read_at(marker: &ProgressMarker, byte: u64, len: u64) -> ProgressMarker {
    let mut marker = marker.clone();
    let ProgressMarker::File {
        start_byte,
        end_byte,
        file_size,
        ..
    } = &mut marker
    else {
        panic!("a file marker");
    };
    (*start_byte, *end_byte, *file_size) = (byte, byte, len);
    marker
}

/// What is written to a renamed file after a start has judged it is said when
/// the next file appears, also when the start had nothing to say of it.
#[tokio::test]
async fn what_is_written_after_a_start_judged_a_file_is_said() {
    for (archived, at_start) in [(8, 0), (4, 1)] {
        let mut run = Run::new(false, &["app.log"]);
        let (at, rotated) = (run.at("app.log"), run.at("app.log.1"));
        let text = "one\ntwo\n";
        std::fs::write(&at, text).unwrap();
        run.fs.seed_committed_from(
            &at,
            archived,
            Some(inode_at(&at)),
            Some(8),
            ContentFingerprint::of(text.as_bytes()),
            ContentFingerprint::of_tail(&text.as_bytes()[..archived as usize]),
        );
        std::fs::rename(&at, &rotated).unwrap();
        run.fs.report_left_behind();
        assert_eq!(run.fs.take_left_behind(), at_start, "from {archived}");
        append(&rotated, "three\n");
        std::fs::write(&at, "fresh\n").unwrap();
        run.settle().await;
        assert_eq!(run.fs.take_left_behind(), 1, "from {archived}: it grew");
    }
}

/// Past the limit no descriptor is kept, and most rotations then are of files
/// with nothing unread: they are looked for, and nothing is said of them.
#[tokio::test]
async fn an_idle_rotation_without_a_descriptor_is_silent() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        run.fs = run.fs.with_hold_limits(0, Duration::from_secs(3600));
        run.archived("app.log", "one\n").await;
        let at = run.at("app.log");
        std::fs::rename(&at, run.at("app.log.1")).unwrap();
        std::fs::write(&at, "fresh\n").unwrap();
        let (events, _guard) = Events::capture();
        run.settle().await;
        assert_eq!(run.lines, ["one", "fresh"], "{mode}");
        assert!(events.levels("no descriptor").is_empty(), "{mode}");
        assert_eq!(run.fs.take_left_behind(), 0, "{mode}");
    }
}

/// Inode numbers are per filesystem. A listed file on another one is some
/// other file, unless it is shown to be this one (a link to it). On the same
/// one the inode is believed only when nothing else is known of the file.
#[test]
fn a_listed_file_on_another_filesystem_is_another_file() {
    let dir = tempfile::tempdir().unwrap();
    let at = |name: &str| dir.path().join(name).display().to_string();
    let text = b"one\ntwo\n";
    std::fs::write(at("old.log"), text).unwrap();
    std::fs::write(at("other.log"), "not it\nat all\n").unwrap();
    let (dev, inode) = dev_ino(&std::fs::metadata(at("old.log")).unwrap()).unwrap();
    let tail = continuity::Tail::at(8, ContentFingerprint::of_tail(text));
    let pages = continuity::Pages::new(ContentFingerprint::of(text).as_ref(), tail.as_ref());
    let listed = |name: &str, dev, pages: &continuity::Pages| {
        let file = Matched {
            path: at(name),
            id: Some((dev, inode)),
            len: 8,
        };
        let files = follow::Listed::from([(inode, vec![file])]);
        FileSource::is_listed(&files, &at("app.log"), inode, pages, None, 8)
    };
    assert!(listed("old.log", dev, &pages));
    assert!(!listed("other.log", dev + 1, &pages), "the same number");
    assert!(listed("old.log", dev + 1, &pages), "a link to it");
    let unknown = continuity::Pages::default();
    assert!(listed("old.log", dev, &unknown), "only the inode is known");
    assert!(!listed("old.log", dev + 1, &unknown), "and says nothing");
}

/// A file is deleted, and its inode number goes to the next new one, which a
/// pattern matches. That is not the file, and what is missing of it is said:
/// at a start, and while the engine runs.
#[tokio::test]
async fn a_listed_file_given_the_inode_of_a_deleted_one_is_not_that_file() {
    let text = "one\ntwo\n";
    for (other, said) in [("another\nfile\n", 1), ("one\ntwo\nmore\n", 0)] {
        let mut run = Run::new(false, &["*.log"]);
        let (at, new) = (run.at("app1.log"), run.at("app2.log"));
        std::fs::write(&new, other).unwrap();
        std::fs::write(&at, "fresh\n").unwrap();
        run.fs.seed_committed_from(
            &at,
            4,
            Some(inode_at(&new)),
            Some(8),
            ContentFingerprint::of(text.as_bytes()),
            ContentFingerprint::of_tail(b"one\n"),
        );
        let (events, _guard) = Events::capture();
        run.fs.report_left_behind();
        let warned = events.levels("the file last archived here");
        assert_eq!(warned, vec![tracing::Level::WARN; said], "{other:?}");
        assert_eq!(run.fs.take_left_behind(), said, "{other:?}");
    }

    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["*.log"]);
        run.fs = run.fs.with_hold_limits(0, Duration::from_secs(3600));
        run.archived("app1.log", "one\n").await;
        let (at, new) = (run.at("app1.log"), run.at("app2.log"));
        std::fs::write(&new, "another\n").unwrap();
        std::fs::write(run.at("next"), "fresh\n").unwrap();
        // The number app1.log had goes to app2.log.
        let cursor = run.fs.cursors.get_mut(&at).unwrap();
        cursor.seen.as_mut().unwrap().inode = Some(inode_at(&new));
        std::fs::rename(run.at("next"), &at).unwrap();
        let (events, _guard) = Events::capture();
        run.settle().await;
        run.lines.sort();
        assert_eq!(run.lines, ["another", "fresh", "one"], "{mode}");
        let warned = events.levels("while no descriptor was kept on it");
        assert_eq!(warned, [tracing::Level::WARN], "{mode}");
        assert_eq!(run.fs.take_left_behind(), 1, "{mode}");
    }
}

/// The new file starts with all that was read of the deleted one. Only the
/// time it was made tells the two apart: what is missing of the old one is not
/// looked for in the new one, whether a pattern matches that or not. Where the
/// time of the last read is not known, the new one is taken for the old one.
#[tokio::test]
async fn a_file_made_after_the_last_read_is_not_searched_for_the_rest_of_that_one() {
    for (mode, whole) in MODES {
        for (name, in_new) in [("app2.log", 0), ("app2.old", 1)] {
            for known in [true, false] {
                for running in [true, false] {
                    let case = format!("{mode}, {name}, known {known}, running {running}");
                    let mut run = Run::new(whole, &["*.log"]);
                    run.fs = run.fs.with_hold_limits(0, Duration::from_secs(3600));
                    run.archived("app1.log", "one\n").await;
                    let (at, new) = (run.at("app1.log"), run.at(name));
                    let seen = run.fs.cursors[&at].seen.clone().unwrap();
                    // Not in the same tick of the filesystem's clock.
                    std::thread::sleep(Duration::from_millis(30));
                    std::fs::write(&new, "one\nmore\n").unwrap();
                    std::fs::write(run.at("next"), "fresh\n").unwrap();
                    std::fs::rename(run.at("next"), &at).unwrap();
                    if !running {
                        let patterns = vec![run.at("*.log")];
                        run.fs =
                            FileSource::with_mode(patterns, TelemetryFormat::Raw, false, whole);
                        let pages = seen.pages;
                        run.fs.seed_committed_from(
                            &at,
                            4,
                            seen.inode,
                            Some(4),
                            pages.content(),
                            pages.tail().map(|tail| tail.fingerprint),
                        );
                    }
                    // The number app1.log had goes to the new file.
                    let cursor = run.fs.cursors.get_mut(&at).unwrap();
                    let was = cursor.seen.as_mut().unwrap();
                    was.inode = Some(inode_at(&new));
                    was.ctime = seen.ctime.filter(|_| known);
                    assert_eq!(was.ctime.is_some(), known, "{case}: the control");

                    let (events, _guard) = Events::capture();
                    if running {
                        run.settle().await;
                    } else {
                        run.fs.report_left_behind();
                    }
                    let gone = if running {
                        "no source pattern matches the name it has now"
                    } else {
                        "cannot be found"
                    };
                    let (gone, taken) = (events.levels(gone), events.levels("5 bytes of "));
                    let warn = tracing::Level::WARN;
                    let as_old = if known { 0 } else { in_new };
                    assert_eq!(gone, vec![warn; usize::from(known)], "{case}");
                    assert_eq!(taken, vec![warn; as_old], "{case}");
                    let said = usize::from(known) + as_old;
                    assert_eq!(run.fs.take_left_behind(), said, "{case}");
                }
            }
        }
    }
}

/// One pass reads a new line of a held file with nothing in flight, and new
/// files, which are applied first and need places. The descriptor of the first
/// is not spare: its range would be in flight with nothing kept to read it
/// again from. The renamed file's gives way.
#[tokio::test]
async fn a_file_read_in_this_pass_keeps_its_descriptor() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["*.log"]);
        run.fs = run.fs.with_hold_limits(3, Duration::from_secs(3600));
        run.archived("p.log", "1\n").await;
        let (at, renamed) = (run.at("p.log"), run.at("r.log"));
        std::fs::write(&renamed, "r\n").unwrap();
        assert_eq!(run.pass().await, ["r"], "{mode}");
        std::fs::rename(&renamed, run.at("r.gone")).unwrap();
        assert!(run.pass().await.is_empty(), "{mode}");
        assert_eq!(run.fs.rotated.len(), 1, "{mode}: with a range in flight");
        assert!(!run.fs.held[&at].outstanding(), "{mode}: the control");

        for name in ["a1.log", "a2.log"] {
            std::fs::write(run.at(name), "new\n").unwrap();
        }
        append(&at, "2\n");
        assert_eq!(run.pass().await, ["new", "new", "2"], "{mode}");
        let held = run.fs.held.get(&at);
        let kept = held.is_some_and(HeldFile::outstanding);
        assert!(kept, "{mode}: its range is in flight");
        assert!(run.fs.held.len() + run.fs.rotated.len() <= 3, "{mode}");
    }
}

/// While a long rest of a renamed file is read, the file at the path waits. No
/// descriptor is left for it, and it is replaced as well: what it held was
/// never read, and that is said.
#[tokio::test]
async fn a_file_that_waited_without_a_descriptor_and_is_replaced_is_said() {
    let mut run = Run::new(false, &["app.log"]);
    run.fs = run.fs.with_hold_limits(1, Duration::from_secs(3600));
    run.archived("app.log", "a0\n").await;
    run.max_records = 1;
    let at = run.at("app.log");
    append(&at, "a1\na2\na3\n");
    std::fs::rename(&at, run.at("app.log.1")).unwrap();
    std::fs::write(&at, "n1\n").unwrap();
    assert_eq!(run.pass().await, ["a1"]);
    assert!(!run.fs.held.contains_key(&at), "no place for it");
    std::fs::rename(&at, run.at("app.log.2")).unwrap();
    std::fs::write(&at, "m1\n").unwrap();
    let (events, _guard) = Events::capture();
    run.settle().await;
    assert_eq!(run.lines, ["a0", "a1", "a2", "a3", "m1"]);
    assert_eq!(events.levels("3 bytes of "), [tracing::Level::WARN]);
    assert_eq!(run.fs.take_left_behind(), 1);
}

/// More files rotated at the same moment than there are places for: those read
/// to their ends are not looked at for a minute more. One line says so for all
/// of them, and what it means.
#[tokio::test]
async fn files_let_go_early_are_said_in_one_line() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["*.log"]);
        run.fs = run.fs.with_hold_limits(4, Duration::from_secs(3600));
        let names: Vec<String> = (0..4).map(|n| run.at(&format!("{n}.log"))).collect();
        for at in &names {
            std::fs::write(at, "old\n").unwrap();
        }
        run.pass().await;
        run.commit().await;
        assert_eq!(run.fs.held.len(), 4, "{mode}: the control");
        for at in &names {
            std::fs::rename(at, format!("{at}.1")).unwrap();
            std::fs::write(at, "new\n").unwrap();
        }
        let (events, _guard) = Events::capture();
        run.settle().await;
        assert_eq!(
            run.lines,
            ["old"; 4].into_iter().chain(["new"; 4]).collect::<Vec<_>>()
        );
        let said = events.levels("4 renamed or removed file(s) were let go");
        assert_eq!(said, [tracing::Level::WARN], "{mode}");
        assert!(
            events.levels("that fails is looked for").is_empty(),
            "{mode}"
        );
        assert_eq!(run.fs.take_left_behind(), 0, "{mode}");
    }
}

/// One of them with a batch still on its way is counted in that line too. The
/// line on its failed range does not speak of what a writer still adds.
#[tokio::test]
async fn a_file_let_go_with_a_range_not_committed_is_counted_too() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        run.fs = run.fs.with_hold_limits(1, Duration::from_secs(3600));
        run.archived("app.log", "one\n").await;
        let at = run.at("app.log");
        append(&at, "two\n");
        std::fs::rename(&at, run.at("app.log.1")).unwrap();
        assert_eq!(run.pass().await, ["two"], "{mode}");
        for _ in 0..3 {
            assert!(run.pass().await.is_empty(), "{mode}: read to its end");
        }
        assert_eq!(run.fs.rotated.len(), 1, "{mode}: the control");
        assert!(!run.fs.rotated[0].resolved(), "{mode}: the control");
        let (events, _guard) = Events::capture();
        assert!(run.fs.make_room(), "{mode}");
        run.fs.report_unheld();
        for said in [
            "that fails is looked for",
            "1 renamed or removed file(s) were let go",
        ] {
            assert_eq!(
                events.levels(said),
                [tracing::Level::WARN],
                "{mode}: {said}"
            );
        }
    }
}

/// Of two renamed files that are archived, the one a writer has added to since
/// keeps its descriptor.
#[tokio::test]
async fn a_renamed_file_that_has_grown_is_let_go_last() {
    for (mode, whole) in MODES {
        for grown in ["a.log", "b.log"] {
            let case = format!("{mode}, {grown}");
            let mut run = Run::new(whole, &["*.log"]);
            run.fs = run.fs.with_hold_limits(2, Duration::from_secs(3600));
            for name in ["a.log", "b.log"] {
                std::fs::write(run.at(name), "old\n").unwrap();
            }
            run.pass().await;
            run.commit().await;
            for name in ["a.log", "b.log"] {
                std::fs::rename(run.at(name), run.at(&format!("{name}.1"))).unwrap();
            }
            run.settle().await;
            assert_eq!(run.fs.rotated.len(), 2, "{case}: the control");
            append(&run.at(&format!("{grown}.1")), "more\n");
            assert!(run.fs.make_room(), "{case}");
            let kept: Vec<&str> = run.fs.rotated.iter().map(|r| r.path.as_str()).collect();
            assert_eq!(kept, [run.at(grown)], "{case}");
            assert_eq!(run.pass().await, ["more"], "{case}");
        }
    }
}

/// During a long read of a renamed file it is given a listed name, or its own
/// back. It is read there from then on, and not through its descriptor too.
#[tokio::test]
async fn a_file_given_a_listed_name_while_it_is_read_on_is_read_once() {
    for (name, fresh) in [("old.log", false), ("old.log", true), ("app.log", false)] {
        let case = format!("renamed to {name}, a new file: {fresh}");
        let mut run = Run::new(false, &["app.log", "old.*"]);
        run.archived("app.log", "a0\n").await;
        run.max_records = 1;
        let (at, gone) = (run.at("app.log"), run.at("app.gone"));
        append(&at, "a1\na2\na3\na4\na5\n");
        std::fs::rename(&at, &gone).unwrap();
        if fresh {
            std::fs::write(&at, "b1\n").unwrap();
        }
        for line in ["a1", "a2"] {
            assert_eq!(run.pass().await, [line], "{case}");
            run.commit().await;
        }
        std::fs::rename(&gone, run.at(name)).unwrap();
        run.settle().await;
        run.lines.sort();
        let mut all = vec!["a0", "a1", "a2", "a3", "a4", "a5"];
        all.extend(fresh.then_some("b1"));
        assert_eq!(run.lines, all, "{case}");
        assert_eq!(run.fs.take_left_behind(), 0, "{case}");
    }
}

/// The same when the read under the listed name is what finds it, and it
/// starts at byte 0 there: with `delete_after_commit`, or with nothing of the
/// file committed. The rest is not read through the descriptor as well.
#[tokio::test]
async fn a_file_read_from_its_start_under_a_listed_name_is_not_read_on() {
    for delete in [true, false] {
        let mut run = Run::with(false, &["*.log"], delete);
        let (a, b, gone) = (run.at("a.log"), run.at("b.log"), run.at("a.gone"));
        std::fs::write(&a, "one\n").unwrap();
        assert_eq!(run.pass().await, ["one"], "{delete}");
        run.max_records = 1;
        append(&a, "two\nthree\nfour\n");
        std::fs::rename(&a, &gone).unwrap();
        assert_eq!(run.pass().await, ["two"], "{delete}");
        std::fs::rename(&gone, &b).unwrap();
        // No discovery finds it first.
        assert_eq!(run.pass_over(&[src(&b)]).await, ["one"], "{delete}");
        let mut rest = Vec::new();
        for _ in 0..6 {
            rest.extend(run.pass_over(&[src(&a), src(&b)]).await);
        }
        assert_eq!(rest, ["two", "three", "four"], "{delete}");
    }
}

/// A descriptor on a renamed file that is only looked at for a while longer
/// does not keep `delete_after_commit` from deleting the file under the listed
/// name it is given.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_renamed_file_given_a_listed_name_is_deleted_there_at_once() {
    for (mode, whole) in MODES {
        let mut run = Run::with(whole, &["app.log", "old.*"], true);
        let (at, gone, listed) = (run.at("app.log"), run.at("app.gone"), run.at("old.log"));
        std::fs::write(&at, "one\n").unwrap();
        run.pass().await;
        // Longer than what the commit covers, so it is not deleted yet.
        append(&at, "two\n");
        run.commit().await;
        std::fs::rename(&at, &gone).unwrap();
        run.settle().await;
        assert_eq!(run.lines, ["one", "two"], "{mode}");
        assert_eq!(run.fs.rotated.len(), 1, "{mode}: still looked at");
        std::fs::rename(&gone, &listed).unwrap();
        run.settle().await;
        assert!(!Path::new(&listed).exists(), "{mode}: {:?}", run.fs.notices);
    }
}

/// A file that changed before its turn in a bounded pass, with no descriptor
/// kept on it, is one lost file: it is not counted again when the next one is
/// found at its path, in the same pass or a later one.
#[tokio::test]
async fn a_file_changed_before_its_turn_is_counted_once() {
    for (mode, whole) in MODES {
        for later in [false, true] {
            let case = format!("{mode}, the next file later: {later}");
            let mut run = Run::new(whole, &["*.log"]);
            run.fs = run.fs.with_hold_limits(0, Duration::from_secs(3600));
            for name in ["a.log", "b.log"] {
                std::fs::write(run.at(name), "1\n").unwrap();
            }
            run.pass().await;
            run.commit().await;
            for name in ["a.log", "b.log"] {
                append(&run.at(name), "2\n");
            }
            let one = PassLimit {
                files: 1,
                bytes: usize::MAX,
            };
            run.fs.limit_next_pass(Some(one), Default::default());
            assert_eq!(run.pass().await, ["2"], "{case}");
            assert_eq!(run.fs.waiting, 1, "{case}: b.log waits");
            std::fs::rename(run.at("b.log"), run.at("b.gone")).unwrap();
            if later {
                run.pass().await;
            }
            std::fs::write(run.at("b.log"), "3\n").unwrap();
            run.settle().await;
            assert_eq!(run.lines, ["1", "1", "2", "3"], "{case}");
            assert_eq!(run.fs.take_lost_while_left().lost, 1, "{case}");
            assert_eq!(run.fs.take_left_behind(), 0, "{case}");
        }
    }
}

/// Two files that left the same path wait for their turn. The read that found
/// one of them at its end says so of that one.
#[tokio::test]
async fn an_end_is_noted_for_the_file_it_was_found_in() {
    let mut run = Run::new(false, &["app.log"]);
    let at = run.at("app.log");
    let mut inodes = Vec::new();
    for name in ["first", "second"] {
        std::fs::write(run.at(name), "one\n").unwrap();
        let file = std::fs::File::open(run.at(name)).unwrap();
        inodes.push(inode_at(&run.at(name)));
        let held = HeldFile::new(file, *inodes.last().unwrap(), None, 0, 0, 0);
        let mut rotated = RotatedFile::new(at.clone(), held, None).followed(0);
        rotated.rewind(0);
        run.fs.rotated.push(rotated);
    }
    run.fs.rotated_drained(&at, inodes[1]);
    let waiting: Vec<bool> = run.fs.rotated.iter().map(|r| r.replaying()).collect();
    assert_eq!(waiting, [true, false]);
}

/// A file cut short and renamed between two passes was not read to its end:
/// what it holds now was never read, and that is said.
#[tokio::test]
async fn a_file_cut_short_before_it_was_renamed_is_not_said_to_be_read() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        run.archived("app.log", "one\ntwo\n").await;
        let at = run.at("app.log");
        // The same file, as `copytruncate` leaves it.
        std::fs::write(&at, "x\n").unwrap();
        std::fs::rename(&at, run.at("app.log.1")).unwrap();
        std::fs::write(&at, "fresh\n").unwrap();
        run.fs.linger = Duration::ZERO;
        let (events, _guard) = Events::capture();
        run.settle().await;
        assert_eq!(run.lines, ["one", "two", "fresh"], "{mode}");
        assert!(events.levels("was read to its end").is_empty(), "{mode}");
        assert!(events.levels("nothing unread").is_empty(), "{mode}");
        let said = events.levels("was cut short to 2 bytes");
        assert_eq!(said, [tracing::Level::ERROR], "{mode}");
        assert_eq!(run.fs.take_left_behind(), 1, "{mode}");
    }
}

/// A renamed file that goes on growing is looked for among the listed names in
/// every pass. The discovery before the pass has just listed them.
#[tokio::test]
async fn a_growing_renamed_file_has_the_patterns_listed_once_a_pass() {
    let mut run = Run::new(false, &["app.log"]);
    run.archived("app.log", "one\n").await;
    let (at, rotated) = (run.at("app.log"), run.at("app.log.1"));
    std::fs::rename(&at, &rotated).unwrap();
    std::fs::write(&at, "fresh\n").unwrap();
    run.settle().await;
    let listings = |run: &Run| {
        let listings = &run.fs.listings;
        listings.load(std::sync::atomic::Ordering::Relaxed)
    };
    let before = listings(&run);
    for n in 0..5 {
        append(&rotated, &format!("late {n}\n"));
        // It is at its end again before it grows the next time.
        for _ in 0..3 {
            run.pass().await;
            run.commit().await;
        }
    }
    assert_eq!(listings(&run) - before, 15);
    run.settle().await;
    let late = run.lines.iter().filter(|line| line.starts_with("late"));
    assert_eq!(late.count(), 5, "{:?}", run.lines);
}
