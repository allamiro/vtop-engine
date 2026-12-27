//! A failed range whose file does not answer when it is handed back, and what
//! is done with the file until the range is archived ([`crate::lost_range`],
//! [`super::missing`]), line by line and as whole files.

use super::follow_tests::{append, inode_at, Run, MODES};
use super::tests::Events;
use super::*;
use crate::continuity::{faults::Away, NO_BIRTH_TIME};
use crate::lost_range::{RangeFile, Reached};

/// The markers of the one window that was read.
fn window(run: &Run) -> (ProgressMarker, ProgressMarker) {
    let [read] = run.reads.as_slice() else {
        panic!("one read: {:?}", run.reads);
    };
    (read.progress_start.clone(), read.progress_end.clone())
}

async fn same(fs: &FileSource, (start, end): &(ProgressMarker, ProgressMarker)) -> RangeFile {
    match fs.reach_range(start, end).await {
        Some(Reached::Same(file)) => file,
        other => panic!("not reached: {other:?}"),
    }
}

/// An I/O error while a range is handed back says nothing of the file: it is
/// not called truncated, and the descriptor on it stays, which is the only way
/// to the range once the file is renamed.
#[tokio::test]
async fn an_io_error_at_the_hand_back_does_not_give_the_range_up() {
    for (mode, whole) in MODES {
        for held in [true, false] {
            let case = format!("{mode}, held: {held}");
            let mut run = Run::new(whole, &["app.log"]);
            let at = run.at("app.log");
            std::fs::write(&at, "one\ntwo\n").unwrap();
            run.pass().await;
            let range = window(&run);
            if !held {
                run.fs.hold_at_most(0);
            }
            let away = Away::new(inode_at(&at));
            for _ in 0..2 {
                let refused = run.fs.replay_from_marker(&range.0).await;
                let said = refused.expect_err(&case).to_string();
                assert!(!said.contains("truncated"), "{case}: {said}");
                assert!(said.contains("read now"), "{case}: {said}");
                let reached = run.fs.reach_range(&range.0, &range.1).await;
                assert!(matches!(reached, Some(Reached::Unopenable(_))), "{case}");
            }
            assert_eq!(run.fs.held.contains_key(&at), held, "{case}");
            drop(away);
            if held {
                std::fs::rename(&at, run.at("elsewhere")).unwrap();
                std::fs::remove_file(run.at("elsewhere")).unwrap();
            }
            same(&run.fs, &range).await;
            run.fs.replay_from_marker(&range.0).await.unwrap();
            assert_eq!(run.pass().await, ["one", "two"], "{case}");
        }
    }
}

/// The same for the descriptor of a file whose range is being read again.
#[tokio::test]
async fn an_io_error_keeps_the_descriptor_a_range_is_read_again_from() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        let at = run.at("app.log");
        std::fs::write(&at, "one\ntwo\n").unwrap();
        run.pass().await;
        let range = window(&run);
        let inode = inode_at(&at);
        std::fs::rename(&at, run.at("elsewhere")).unwrap();
        std::fs::remove_file(run.at("elsewhere")).unwrap();
        run.fs.replay_from_marker(&range.0).await.unwrap();
        assert_eq!(run.fs.rotated.len(), 1, "{mode}");
        let away = Away::new(inode);
        run.fs.replay_from_marker(&range.0).await.unwrap_err();
        assert_eq!(run.fs.rotated.len(), 1, "{mode}: at a second hand-back");
        drop(away);
        // The file has no name any more: the descriptor is the way to it.
        same(&run.fs, &range).await;
        // And when the read itself fails.
        run.fs.replay_from_marker(&range.0).await.unwrap();
        run.fs.rotated[0].follow = None;
        run.fs.fail_rereads(1, crate::rotated::HOLD_FOR);
        run.reads.clear();
        assert!(run.pass().await.is_empty(), "{mode}: one read fails");
        assert_eq!(
            run.fs.take_refused_rereads(),
            std::slice::from_ref(&at),
            "{mode}"
        );
        assert_eq!(run.fs.rotated.len(), 1, "{mode}: at a read");
        run.fs.replay_from_marker(&range.0).await.unwrap();
        run.reads.clear();
        assert_eq!(run.pass().await, ["one", "two"], "{mode}");
        // A file that is not the one is let go.
        run.fs.replay_from_marker(&range.0).await.unwrap();
        run.fs.rotated[0].follow = None;
        let other = VtopError::Source("not the file".into());
        run.fs.rotated_read_failed(&at, other);
        assert!(run.fs.rotated.is_empty(), "{mode}");
    }
}

/// A re-read that fails and is tried again is named once, and known to fail
/// until the range is read: for the file the range is of, and for no other.
#[tokio::test]
async fn a_re_read_that_fails_is_named_once_and_known_until_the_range_is_read() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        let at = run.at("app.log");
        std::fs::write(&at, "one\ntwo\n").unwrap();
        run.pass().await;
        let (start, end) = window(&run);
        let old = inode_at(&at);
        std::fs::rename(&at, run.at("elsewhere")).unwrap();
        std::fs::write(&at, "fresh\n").unwrap();
        let of = |path: &str, inode: u64| {
            let mut marker = start.clone();
            if let ProgressMarker::File {
                path: p, inode: i, ..
            } = &mut marker
            {
                (*p, *i) = (path.to_owned(), Some(inode));
            }
            marker
        };
        run.fs.replay_from_marker(&start).await.unwrap();
        assert!(!run.fs.reread_fails(&start), "{mode}: not read yet");

        run.fs.fail_rereads(2, crate::rotated::HOLD_FOR);
        run.lines.clear();
        let mut named = Vec::new();
        for _ in 0..4 {
            run.pass().await;
            named.extend(run.fs.take_failing_rereads());
            if run.fs.rereads_to_fail == 0 {
                break;
            }
        }
        assert_eq!(run.fs.rereads_to_fail, 0, "{mode}: it is tried again");
        assert_eq!(named, std::slice::from_ref(&at), "{mode}: once");
        assert!(run.fs.reread_fails(&start), "{mode}");
        assert!(run.fs.reread_fails(&end), "{mode}: either marker");
        let new = inode_at(&at);
        let another = run.at("other.log");
        assert!(!run.fs.reread_fails(&of(&at, new)), "{mode}: the new file");
        assert!(!run.fs.reread_fails(&of(&another, old)), "{mode}: no such");
        assert!(run.fs.take_refused_rereads().is_empty(), "{mode}: not lost");

        for _ in 0..3 {
            run.pass().await;
        }
        run.lines.sort();
        assert_eq!(run.lines, ["fresh", "one", "two"], "{mode}: each once");
        assert!(!run.fs.reread_fails(&start), "{mode}: it was read");
        assert!(run.fs.take_failing_rereads().is_empty(), "{mode}");
    }
}

/// Each answer about the file of a range.
#[tokio::test]
async fn a_range_is_reached_only_in_the_file_it_was_read_from() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        let at = run.at("app.log");
        let page = "x".repeat(4_999) + "\n";
        std::fs::write(&at, format!("{page}one\ntwo\n")).unwrap();
        run.pass().await;
        run.fs.hold_at_most(0);
        let range = window(&run);
        let reach = || async { run.fs.reach_range(&range.0, &range.1).await.unwrap() };

        append(&at, "three\n");
        same(&run.fs, &range).await;
        std::fs::rename(&at, run.at("app.log.1")).unwrap();
        same(&run.fs, &range).await;
        std::fs::write(&at, "fresh\n").unwrap();
        same(&run.fs, &range).await;
        std::fs::remove_file(run.at("app.log.1")).unwrap();
        let other = reach().await;
        let told = matches!(other, Reached::Other { same_start: false });
        assert!(told, "{mode}: another file: {other:?}");
        std::fs::remove_file(&at).unwrap();
        let gone = reach().await;
        assert!(matches!(gone, Reached::Gone), "{mode}: {gone:?}");
    }
}

/// The file of a range was renamed, and its directory cannot be listed: the
/// range is not given up, however many ask, and the file is found once it can.
#[cfg(unix)]
#[tokio::test]
async fn a_directory_that_cannot_be_listed_does_not_give_the_range_up() {
    use std::os::unix::fs::PermissionsExt;
    let mode = |dir: &Path, mode| {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    for (kind, whole) in MODES {
        for (once, replaced) in [(false, false), (false, true), (true, false), (true, true)] {
            let case = format!("{kind}, listed once: {once}, replaced: {replaced}");
            let mut run = Run::new(whole, &["app.log"]);
            let at = run.at("app.log");
            std::fs::write(&at, "one\ntwo\n").unwrap();
            run.pass().await;
            run.fs.hold_at_most(0);
            let range = window(&run);
            std::fs::rename(&at, run.at("app.log.1")).unwrap();
            if replaced {
                std::fs::write(&at, "fresh\n").unwrap();
            }
            run.fs.list_names_once(once);
            // Its files can be opened by name, and it cannot be listed.
            mode(run.dir.path(), 0o311);
            if std::fs::read_dir(run.dir.path()).is_ok() {
                mode(run.dir.path(), 0o755);
                return; // no mode stops this user
            }
            let mut answers = Vec::new();
            for _ in 0..2 {
                answers.push(run.fs.reach_range(&range.0, &range.1).await);
            }
            mode(run.dir.path(), 0o755);
            for answer in answers {
                let Some(Reached::Unopenable(why)) = answer else {
                    panic!("{case}: {answer:?}");
                };
                assert!(
                    why.to_string().contains("cannot be listed"),
                    "{case}: {why}"
                );
            }
            same(&run.fs, &range).await;
        }
    }
}

/// With no descriptor to spare a range takes the place of a file that is
/// archived. Where each place is on a file that is itself read again, it is
/// refused for that, and the file is there all the same. A place is free once
/// the file on it is archived and a read finds nothing more in it: before that
/// it can hold lines nobody has read, which its descriptor alone may reach. That
/// read is not the next one, which is of the file at the path.
#[tokio::test]
async fn a_range_waits_only_for_descriptors_that_are_in_use() {
    for (mode, whole) in MODES {
        for busy in [false, true] {
            let case = format!("{mode}, busy: {busy}");
            let mut run = Run::new(whole, &["*.log"]);
            let mut ranges = Vec::new();
            for name in ["a", "b", "c"] {
                let at = run.at(&format!("{name}.log"));
                std::fs::write(&at, format!("{name}\n")).unwrap();
                assert_eq!(run.pass().await, [name], "{case}");
                ranges.push(window(&run));
                if busy || name == "c" {
                    run.reads.clear();
                } else {
                    run.commit().await;
                }
            }
            let start = &ranges[2].0;
            run.fs.hold_at_most(2);
            std::fs::rename(run.at("c.log"), run.at("c.log.1")).unwrap();
            if busy {
                for (name, range) in ["a", "b"].iter().zip(&ranges) {
                    let at = run.at(&format!("{name}.log"));
                    std::fs::rename(&at, format!("{at}.1")).unwrap();
                    run.fs.replay_from_marker(&range.0).await.unwrap();
                }
                assert_eq!(run.fs.rotated.len(), 2, "{case}");
                let refused = run.fs.replay_from_marker(start).await;
                let said = refused.expect_err(&case).to_string();
                assert!(said.contains("all 2 descriptors"), "{case}: {said}");
                same(&run.fs, &ranges[2]).await;
                let mut again = run.pass().await;
                again.sort();
                assert_eq!(again, ["a", "b"], "{case}");
                run.commit().await;
                assert!(run.fs.replay_from_marker(start).await.is_err(), "{case}");
                run.settle().await;
            } else {
                append(&run.at("a.log"), "more a\n");
                append(&run.at("b.log"), "more b\n");
                assert_eq!(run.pass().await.len(), 2, "{case}");
                run.commit().await;
                assert_eq!(run.fs.held.len(), 2, "{case}: each place is taken");
            }
            run.fs.replay_from_marker(start).await.expect(&case);
            assert_eq!(run.pass().await, ["c"], "{case}");
        }
    }
}

/// Nothing is left where the file was, or something that is no file: that is an
/// answer, and the range is not asked about for ever.
#[tokio::test]
async fn a_range_is_not_looked_for_where_no_file_can_be() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["logs/app.log"]);
        let (dir, at) = (run.at("logs"), run.at("logs/app.log"));
        std::fs::create_dir(&dir).unwrap();
        std::fs::write(&at, "one\ntwo\n").unwrap();
        run.pass().await;
        run.fs.hold_at_most(0);
        let (start, end) = window(&run);
        std::fs::remove_file(&at).unwrap();
        std::fs::create_dir(&at).unwrap();
        let other = run.fs.reach_range(&start, &end).await.unwrap();
        let told = matches!(other, Reached::Other { same_start: false });
        assert!(told, "{mode}: a directory at the path: {other:?}");
        std::fs::remove_dir_all(&dir).unwrap();
        let gone = run.fs.reach_range(&start, &end).await.unwrap();
        assert!(
            matches!(gone, Reached::Gone),
            "{mode}: no directory: {gone:?}"
        );
    }
}

/// Markers of two files say nothing of either, and a marker of another path says
/// nothing of this one, though the file has both names.
#[tokio::test]
async fn markers_of_two_files_prove_nothing() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        let at = run.at("app.log");
        std::fs::write(&at, "one\ntwo\n").unwrap();
        run.pass().await;
        let (start, end) = window(&run);
        let other = |marker: &ProgressMarker, new_path: bool| {
            let mut marker = marker.clone();
            let ProgressMarker::File { path, inode, .. } = &mut marker else {
                panic!("a file marker");
            };
            if new_path {
                path.push_str(".1");
            } else {
                *inode = inode.map(|inode| inode + 1);
            }
            marker
        };
        for new_path in [true, false] {
            let start = other(&start, new_path);
            let reached = run.fs.reach_range(&start, &end).await;
            assert!(reached.is_none(), "{mode}, {new_path}: {reached:?}");
        }
        let file = same(&run.fs, &(start.clone(), end.clone())).await;
        assert!(file.holds(&start, &end).unwrap(), "{mode}");
        let linked = run.at("app.log.1");
        std::fs::hard_link(&at, &linked).unwrap();
        let (start, end) = (other(&start, true), other(&end, true));
        assert!(!file.holds(&start, &end).unwrap(), "{mode}: of {linked}");
    }
}

/// Where a recognised file was resumed is an answer only as long as the file
/// holds what it was recognised by.
#[tokio::test]
async fn a_file_written_anew_is_not_resumed_where_the_old_one_was() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        let at = run.at("app.log");
        std::fs::write(&at, "one\ntwo\n").unwrap();
        run.pass().await;
        let range = window(&run);
        let file = same(&run.fs, &range).await;
        assert!(file.resumed().unwrap().is_none(), "{mode}: not recognised");
        let file = file.resumed_at(Some(&range.1));
        assert_eq!(file.resumed().unwrap(), Some(&range.1), "{mode}");
        std::fs::write(&at, "ONE\nTWO\nTHREE\n").unwrap();
        assert!(file.resumed().unwrap().is_none(), "{mode}: written anew");
    }
}

/// The file of a failed range was deleted, and a new one has its inode, its
/// first page and its page below the range. What that has in between is its
/// own, and is not archived for the range, whichever way the range is asked for
/// and wherever the new file is: the range is answered as gone, which the
/// engine reports. The new file is read from its start, also at the old path,
/// if a pattern matches it. The file itself is still found where it is, and so
/// it is where no file says when it was made.
#[tokio::test]
async fn a_failed_range_is_not_read_from_a_new_file_with_its_inode() {
    let (old, other) = alike_in_both_pages();
    for (mode, whole) in MODES {
        for name in ["app.log", "app.log.1", "b.log"] {
            for (is_new, birth_times) in [(true, true), (false, true), (false, false)] {
                let case = format!("{mode}, {name}, new {is_new}, birth times {birth_times}");
                let mut run = Run::new(whole, &["*.log"]);
                run.max_records = 10_000;
                let (at, now) = (run.at("app.log"), run.at(name));
                std::fs::write(&at, &old).unwrap();
                run.pass().await;
                // None is on the file now, and one may be opened for it.
                run.fs.hold_at_most(1);
                let (mut start, mut end) = window(&run);
                // Not in the same tick of the filesystem's clock.
                std::thread::sleep(Duration::from_millis(30));
                if is_new {
                    std::fs::remove_file(&at).unwrap();
                    std::fs::write(&now, &other).unwrap();
                } else if name == "app.log" {
                    append(&at, "more\n");
                } else {
                    std::fs::rename(&at, &now).unwrap();
                }
                let of = inode_at(&now);
                for marker in [&mut start, &mut end] {
                    if let ProgressMarker::File { inode, .. } = marker {
                        *inode = Some(of);
                    }
                }
                let cursor = run.fs.cursors.get_mut(&at).unwrap();
                cursor.seen.as_mut().unwrap().inode = Some(of);

                NO_BIRTH_TIME.set(!birth_times);
                let reached = run.fs.reach_range(&start, &end).await;
                let back = run.fs.replay_from_marker(&start).await;
                NO_BIRTH_TIME.set(false);
                if !is_new {
                    let found = matches!(reached, Some(Reached::Same(_)));
                    assert!(found && back.is_ok(), "{case}: {reached:?}, {back:?}");
                    continue;
                }
                let gone = match reached {
                    Some(Reached::Gone) => name != "app.log",
                    Some(Reached::Other { same_start }) => name == "app.log" && !same_start,
                    _ => false,
                };
                assert!(gone && back.is_err(), "{case}: {reached:?}");
                assert!(run.fs.rotated.is_empty(), "{case}");
                let read = run.pass().await;
                let all: Vec<_> = other.lines().filter(|_| name != "app.log.1").collect();
                assert!(read == all, "{case}: {} lines", read.len());
            }
        }
    }
}

/// More than two pages, and the same with another line between them.
fn alike_in_both_pages() -> (String, String) {
    let one: String = (0..1_500).map(|n| format!("line {n}\n")).collect();
    let other = one.replace("line 700\n", "LINE 700\n");
    let (page, last) = (
        ContentFingerprint::MAX_LEN,
        one.len() - ContentFingerprint::MAX_LEN,
    );
    assert!(one != other && one[..page] == other[..page] && one[last..] == other[last..]);
    (one, other)
}

/// The two markers of a range as a read would have made them of the file with
/// this inode, or with this ctime.
fn with(
    range: &(ProgressMarker, ProgressMarker),
    of: Option<u64>,
    at: Option<DateTime<Utc>>,
) -> (ProgressMarker, ProgressMarker) {
    let mut range = range.clone();
    for marker in [&mut range.0, &mut range.1] {
        if let ProgressMarker::File { inode, ctime, .. } = marker {
            *inode = of.or(*inode);
            *ctime = at.map(|at| at.to_rfc3339()).or(ctime.take());
        }
    }
    range
}

/// A descriptor stands for the ranges read while it was held. One that was taken
/// on a new file, which has the inode and the pages of the range's, does not:
/// the range is refused, wherever the new file is, and a late commit of it does
/// not count for the new file's, which are read again from their start.
#[tokio::test]
async fn a_descriptor_taken_after_a_read_does_not_stand_for_its_file() {
    let (old, other) = alike_in_both_pages();
    for (mode, whole) in MODES {
        for renamed in [false, true] {
            for committed_late in [false, true] {
                let case = format!("{mode}, renamed {renamed}, late {committed_late}");
                let mut run = Run::new(whole, &["app.log"]);
                run.max_records = 10_000;
                let at = run.at("app.log");
                // All descriptors are on other files.
                run.fs.hold_at_most(0);
                std::fs::write(&at, &old).unwrap();
                run.pass().await;
                let in_flight = window(&run);
                std::fs::remove_file(&at).unwrap();
                // Not in the same tick of the filesystem's clock.
                std::thread::sleep(Duration::from_millis(30));
                std::fs::write(&at, &other).unwrap();
                let of = inode_at(&at);
                let old_range = with(&in_flight, Some(of), None);
                let cursor = run.fs.cursors.get_mut(&at).unwrap();
                cursor.seen.as_mut().unwrap().inode = Some(of);
                run.fs.hold_at_most(4);
                let lines: Vec<_> = other.lines().collect();
                assert!(run.pass().await == lines, "{case}: the control");
                assert_eq!(run.fs.held[&at].inode, of, "{case}: the control");
                let new = run.reads.pop().unwrap().progress_start;
                if renamed {
                    std::fs::rename(&at, run.at("elsewhere")).unwrap();
                    std::fs::write(&at, "fresh\n").unwrap();
                    assert_eq!(run.pass().await, ["fresh"], "{case}");
                    assert_eq!(run.fs.rotated.len(), 1, "{case}: the control");
                }

                if committed_late {
                    run.fs.commit_progress(&old_range.1).await.unwrap();
                    run.fs.replay_from_marker(&new).await.unwrap();
                    assert!(run.pass().await == lines, "{case}: all of it again");
                    continue;
                }
                let refused = run.fs.replay_from_marker(&old_range.0).await;
                assert!(refused.is_err(), "{case}");
                let reached = run.fs.reach_range(&old_range.0, &old_range.1).await;
                let is_new = matches!(reached, Some(Reached::Other { .. }));
                assert!(is_new, "{case}: {reached:?}");
                assert!(run.pass().await.is_empty(), "{case}: nothing is for it");
                // The new file's own range is still read again.
                run.fs.replay_from_marker(&new).await.unwrap();
                assert!(run.pass().await == lines, "{case}: its own range");
            }
        }
    }
}

/// A file made while the clock was ahead, read after that was set back, and
/// changed once it had passed that time again: its times say that it is a new
/// one. A failed range of it is read from it all the same, wherever it is, if it
/// has the bytes that were read. With other bytes in between it is another
/// content, and without a digest nothing tells it from a new file.
#[tokio::test]
async fn a_failed_range_is_read_from_its_file_after_the_clock_was_set_back() {
    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Known {
        Same,
        Other,
        NoDigest,
        /// Nor a digest, but the descriptor held at that read.
        Held,
    }
    let (old, other) = alike_in_both_pages();
    for (mode, whole) in MODES {
        for name in ["app.log", "app.log.1"] {
            for known in [Known::Same, Known::Other, Known::NoDigest, Known::Held] {
                let case = format!("{mode}, {name}, {known:?}");
                let mut run = Run::new(whole, &["app.log"]);
                run.max_records = 10_000;
                let (at, now) = (run.at("app.log"), run.at(name));
                std::fs::write(&at, &old).unwrap();
                run.pass().await;
                let born = continuity::born(&std::fs::File::open(&at).unwrap()).unwrap();
                let back = Some(born - Duration::from_secs(3_600));
                let (start, mut end) = with(&window(&run), None, back);
                if matches!(known, Known::NoDigest | Known::Held) {
                    end = end.with_prefix_digest(None);
                }
                if known == Known::Held {
                    run.fs.held.get_mut(&at).unwrap().read_at(back);
                } else {
                    run.fs.hold_at_most(1);
                }
                if known == Known::Other {
                    // In place: the inode and the time it was made stay.
                    std::fs::write(&at, &other).unwrap();
                }
                if name != "app.log" {
                    std::fs::rename(&at, &now).unwrap();
                }

                let is_it = matches!(known, Known::Same | Known::Held);
                let first = run.fs.replay_from_marker(&start).await;
                assert_eq!(first.is_ok(), known == Known::Held, "{case}: {first:?}");
                if known == Known::Held {
                    // At its path the file is read there, not by the descriptor.
                    let is_away = name != "app.log";
                    assert_eq!(run.fs.rotated.len(), usize::from(is_away), "{case}");
                }
                for _ in 0..2 {
                    let reached = run.fs.reach_range(&start, &end).await;
                    let is_reached = matches!(reached, Some(Reached::Same(_)));
                    assert_eq!(is_reached, is_it, "{case}: {reached:?}");
                }
                let asked = usize::from(matches!(known, Known::Same | Known::Other));
                assert_eq!(run.fs.new_files.answers(), asked, "{case}: read once");
                // What is known of the range by now is known at the hand-back.
                let back = run.fs.replay_from_marker(&start).await;
                assert_eq!(back.is_ok(), is_it, "{case}: {back:?}");
                if is_it {
                    let again = run.pass().await;
                    assert!(again == old.lines().collect::<Vec<_>>(), "{case}");
                }
            }
        }
    }
}

/// The engine keeps the file of a range that it archives in parts, and asks
/// before each part whether it is the range's. A file that was found by the
/// source's descriptor, which was held when the range was read, still is after
/// that one is closed and the file has no name any more: its times say that it is
/// a new one, no digest says otherwise, and nothing else is left of it. That
/// stands for no read before the descriptor was held, and for no other content.
#[tokio::test]
async fn a_file_reached_by_its_descriptor_is_known_after_that_is_closed() {
    use std::os::unix::fs::FileExt;
    let (text, _) = alike_in_both_pages();
    let len = text.len() as u64;
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        run.max_records = 10_000;
        let at = run.at("app.log");
        std::fs::write(&at, &text).unwrap();
        run.pass().await;
        let born = continuity::born(&std::fs::File::open(&at).unwrap()).unwrap();
        let back = Some(born - Duration::from_secs(3_600));
        let (start, end) = with(&window(&run), None, back);
        let range = (start, end.with_prefix_digest(None));
        run.fs.held.get_mut(&at).unwrap().read_at(back);

        let file = same(&run.fs, &range).await;
        let (records, bytes) = if whole {
            (10_000, 1_000)
        } else {
            (10, 1 << 20)
        };
        let part = file
            .read(0, len, records, bytes, None)
            .await
            .unwrap()
            .unwrap();
        let ProgressMarker::File { end_byte, .. } = &part.progress_end else {
            panic!("a file marker");
        };
        assert!((1..len).contains(end_byte), "{mode}: a part of it");
        let writer = std::fs::File::options().write(true).open(&at).unwrap();
        run.fs.hold_at_most(0);
        std::fs::remove_file(&at).unwrap();
        let reached = run.fs.reach_range(&range.0, &range.1).await;
        let is_gone = matches!(reached, Some(Reached::Gone));
        assert!(is_gone, "{mode}: the control: {reached:?}");

        assert!(file.holds(&range.0, &range.1).unwrap(), "{mode}");
        let rest = file.read(*end_byte, len, 10_000, 1 << 20, None).await;
        let rest = rest.unwrap().unwrap();
        let all = [part.records.concat(), rest.records.concat()].concat();
        let read = if whole {
            text.clone()
        } else {
            text.replace('\n', "")
        };
        assert!(all == read.as_bytes(), "{mode}: to its end");

        let before = back.map(|at| at - Duration::from_secs(1));
        let earlier = with(&range, None, before);
        let is_it = file.holds(&earlier.0, &earlier.1).unwrap();
        assert!(!is_it, "{mode}: read before the descriptor was held");
        writer.write_all_at(b"LINE", 0).unwrap();
        assert!(
            !file.holds(&range.0, &range.1).unwrap(),
            "{mode}: rewritten"
        );
    }
}

/// The rows of a file are those of its path too: one under another name has the
/// inode and the pages of the same file, and is archived as its own source.
#[tokio::test]
async fn a_row_of_another_path_is_not_one_of_the_file() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        std::fs::write(run.at("app.log"), "one\ntwo\n").unwrap();
        run.pass().await;
        let range = window(&run);
        let file = same(&run.fs, &range).await;
        assert!(file.holds(&range.0, &range.1).unwrap(), "{mode}");
        let mut other = range.clone();
        for marker in [&mut other.0, &mut other.1] {
            if let ProgressMarker::File { path, .. } = marker {
                *path = run.at("other.log");
            }
        }
        assert!(!file.holds(&other.0, &other.1).unwrap(), "{mode}");
    }
}

/// The same without a digest, of a file that was no longer than a page when the
/// range was read: that page holds every byte, and the marker the range is handed
/// back by has it too. What the file has grown by since changes nothing, and with
/// other bytes it is another file.
#[tokio::test]
async fn a_failed_range_of_a_short_file_needs_no_digest() {
    for (mode, whole) in MODES {
        for name in ["app.log", "app.log.1"] {
            for (now_holds, is_it) in [
                ("one\ntwo\n", true),
                ("one\ntwo\nthree\n", true),
                ("one\nTWO\n", false),
                ("one\nTWO\nthree\n", false),
            ] {
                let case = format!("{mode}, {name}, {now_holds:?}");
                let mut run = Run::new(whole, &["app.log"]);
                let at = run.at("app.log");
                std::fs::write(&at, "one\ntwo\n").unwrap();
                run.pass().await;
                run.fs.hold_at_most(1);
                let born = continuity::born(&std::fs::File::open(&at).unwrap()).unwrap();
                let back = Some(born - Duration::from_secs(3_600));
                let (start, end) = with(&window(&run), None, back);
                let end = end.with_prefix_digest(None);
                // In place: the inode and the time it was made stay.
                std::fs::write(&at, now_holds).unwrap();
                std::fs::rename(&at, run.at(name)).unwrap();

                let first = run.fs.replay_from_marker(&start).await;
                assert_eq!(first.is_ok(), is_it, "{case}: {first:?}");
                let reached = run.fs.reach_range(&start, &end).await;
                let is_reached = matches!(reached, Some(Reached::Same(_)));
                assert_eq!(is_reached, is_it, "{case}: {reached:?}");
                if is_it {
                    let again = run.pass().await;
                    assert_eq!(again[..2], ["one", "two"], "{case}");
                }
            }
        }
    }
}

/// A range that ends in the first page of a longer file. The marker it is handed
/// back by does not say where it ends, and has not all of the file: the hand-back
/// is refused until the search, which knows the end, has compared that page.
#[tokio::test]
async fn a_failed_range_in_the_first_page_of_a_long_file_needs_no_digest() {
    for is_it in [true, false] {
        let mut run = Run::new(false, &["app.log"]);
        run.max_records = 1;
        let at = run.at("app.log");
        let text = format!("one\ntwo\n{}\n", "x".repeat(5_000));
        std::fs::write(&at, &text).unwrap();
        assert_eq!(run.pass().await[..1], ["one"]);
        run.fs.hold_at_most(0);
        let born = continuity::born(&std::fs::File::open(&at).unwrap()).unwrap();
        let back = Some(born - Duration::from_secs(3_600));
        let read = &run.reads[0];
        let range = (read.progress_start.clone(), read.progress_end.clone());
        let (start, end) = with(&range, None, back);
        let end = end.with_prefix_digest(None);
        if !is_it {
            // Behind the range, and in the first page.
            std::fs::write(&at, text.replace("two\n", "TWO\n")).unwrap();
        }

        run.fs.replay_from_marker(&start).await.unwrap_err();
        let reached = run.fs.reach_range(&start, &end).await;
        let is_reached = matches!(reached, Some(Reached::Same(_)));
        assert_eq!(is_reached, is_it, "{reached:?}");
        let back = run.fs.replay_from_marker(&start).await;
        assert_eq!(back.is_ok(), is_it, "{back:?}");
    }
}

/// The same when a pass asked about the file before the range did, from where it
/// reads. What the search for the range finds out by its digest is known at the
/// next hand-back, or that would be refused each time.
#[tokio::test]
async fn a_failed_range_is_handed_back_though_a_pass_asked_about_its_file_first() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        let at = run.at("app.log");
        // Longer than a page, or the first hand-back would know it by that.
        run.archived("app.log", &format!("{}\n", "x".repeat(5_000)))
            .await;
        append(&at, "three\n");
        assert_eq!(run.pass().await, ["three"], "{mode}");
        run.fs.hold_at_most(0);
        let born = continuity::born(&std::fs::File::open(&at).unwrap()).unwrap();
        let back = Some(born - Duration::from_secs(3_600));
        let (start, end) = with(&window(&run), None, back);
        let cursor = run.fs.cursors.get_mut(&at).unwrap();
        cursor.seen.as_mut().unwrap().ctime = back;
        append(&at, "four\n");
        assert_eq!(run.pass().await, ["four"], "{mode}: read on");
        assert_eq!(run.fs.new_files.answers(), 1, "{mode}: the control");

        let first = run.fs.replay_from_marker(&start).await;
        assert!(first.is_err(), "{mode}: nothing was asked of the range");
        same(&run.fs, &(start.clone(), end)).await;
        run.fs.replay_from_marker(&start).await.unwrap();
        assert_eq!(run.pass().await, ["three", "four"], "{mode}");
    }
}

/// Names that are kept for many ranges are listed again when asked for: a file
/// renamed since is not found by the old ones.
#[tokio::test]
async fn names_are_listed_once_and_again_when_asked_for() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        let at = run.at("app.log");
        std::fs::write(&at, "one\ntwo\n").unwrap();
        run.pass().await;
        run.fs.hold_at_most(0);
        let range = window(&run);
        run.fs.list_names_once(true);
        assert!(!run.fs.list_names_again(), "{mode}: none listed yet");
        std::fs::rename(&at, run.at("app.log.1")).unwrap();
        same(&run.fs, &range).await;
        std::fs::rename(run.at("app.log.1"), run.at("app.log.2")).unwrap();
        let old = run.fs.reach_range(&range.0, &range.1).await;
        assert!(matches!(old, Some(Reached::Gone)), "{mode}: {old:?}");
        assert!(run.fs.list_names_again(), "{mode}");
        same(&run.fs, &range).await;
        std::fs::rename(run.at("app.log.2"), run.at("app.log.3")).unwrap();
        run.fs.list_names_once(false);
        assert!(!run.fs.list_names_again(), "{mode}: none are kept");
        same(&run.fs, &range).await;
        std::fs::rename(run.at("app.log.3"), run.at("app.log.4")).unwrap();
        same(&run.fs, &range).await;
    }
}

#[tokio::test]
async fn a_file_cut_inside_a_range_is_told_from_another_file() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        let at = run.at("app.log");
        let page = "x".repeat(4_999) + "\n";
        std::fs::write(&at, format!("{page}one\ntwo\n")).unwrap();
        run.pass().await;
        let (start, end) = window(&run);
        std::fs::write(&at, &page).unwrap();
        let cut = run.fs.reach_range(&start, &end).await.unwrap();
        let told = matches!(cut, Reached::Other { same_start: true });
        assert!(told, "{mode}: {cut:?}");
        // As long again, with other bytes above the first page.
        append(&at, "ONE\nTWO\n");
        let rewritten = run.fs.reach_range(&start, &end).await.unwrap();
        let told = matches!(rewritten, Reached::Other { same_start: true });
        assert!(told, "{mode}: {rewritten:?}");
    }
}

/// A part of a file is read as the source reads it, with markers that say as
/// much as its own, and the cursor stays.
#[tokio::test]
async fn a_part_of_a_reached_file_is_read_on_its_own() {
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        let at = run.at("app.log");
        std::fs::write(&at, "one\ntwo\nthree\nfour\n").unwrap();
        run.pass().await;
        let range = window(&run);
        run.commit().await;
        let file = same(&run.fs, &range).await;
        assert_eq!(file.source().source_name, at);

        let part = file.read(4, 14, 100, 1 << 20, None).await.unwrap().unwrap();
        assert_eq!(
            part.records.concat(),
            if whole {
                &b"two\nthree\n"[..]
            } else {
                b"twothree"
            },
            "{mode}"
        );
        assert_eq!(part.verbatim, whole, "{mode}");
        let (from, to) = (&part.progress_start, &part.progress_end);
        let ProgressMarker::File {
            start_byte,
            end_byte,
            ..
        } = to
        else {
            panic!("a file marker");
        };
        assert_eq!((*start_byte, *end_byte), (4, 14), "{mode}");
        assert!(to.content_fingerprint().is_some(), "{mode}");
        assert_eq!(
            to.tail_fingerprint().cloned(),
            ContentFingerprint::of_tail(b"one\ntwo\nthree\n"),
            "{mode}"
        );
        assert!(file.holds(from, to).unwrap(), "{mode}: its own row");

        if whole {
            let some = file.read(4, 14, 100, 4, None).await.unwrap().unwrap();
            assert_eq!(some.records, [b"two\n"], "as much as asked for");
        } else {
            let some = file.read(4, 14, 1, 1 << 20, None).await.unwrap().unwrap();
            assert_eq!(some.records, [b"two"], "as much as asked for");
            // A line that crosses the end is not how the range ended.
            let inside = file.read(4, 12, 100, 1 << 20, None).await.unwrap();
            assert!(inside.is_none(), "{inside:?}");
        }
        let last = file
            .read(14, 19, 100, 1 << 20, None)
            .await
            .unwrap()
            .unwrap();
        let four = if whole { &b"four\n"[..] } else { b"four" };
        assert_eq!(last.records, [four], "{mode}: to the end of the file");
        let beyond = file.read(14, 99, 100, 1 << 20, None).await.unwrap();
        assert!(beyond.is_none(), "{mode}: the file ends before");
        assert!(run.pass().await.is_empty(), "{mode}: the cursor stays");

        // A row of what was at the inode before does not hold here.
        std::fs::write(&at, "ONE\nTWO\nTHREE\nFOUR\nFIVE\n").unwrap();
        assert!(!file.holds(from, to).unwrap(), "{mode}");
        let away = Away::new(inode_at(&at));
        file.holds(from, to).expect_err("could not find out");
        drop(away);
    }
}

/// `delete_after_commit` waits for a range that is not archived, though the
/// position is at the end of the file, and for that range only.
#[tokio::test]
async fn a_delete_waits_for_a_range_that_is_not_archived() {
    for (mode, whole) in MODES {
        let mut run = Run::with(whole, &["app.log"], true);
        let at = run.at("app.log");
        std::fs::write(&at, "one\ntwo\n").unwrap();
        run.pass().await;
        let (start, end) = window(&run);
        run.fs.keep_for_range(&start, &end, false);
        // Another range with the same start.
        run.fs.keep_for_range(&start, &start, false);
        run.fs.release_for_range(&start, &start);
        run.settle().await;
        assert!(Path::new(&at).exists(), "{mode}: kept");
        run.fs.release_for_range(&start, &end);
        run.settle().await;
        assert!(!Path::new(&at).exists(), "{mode}: {:?}", run.fs.notices);
    }
}

/// One that was given up keeps the file for good, and a line says so once.
#[tokio::test]
async fn a_file_with_a_range_that_was_given_up_is_kept_and_named_once() {
    for (mode, whole) in MODES {
        let (events, _guard) = Events::capture();
        let mut run = Run::with(whole, &["app.log"], true);
        let at = run.at("app.log");
        std::fs::write(&at, "one\ntwo\n").unwrap();
        run.pass().await;
        let (start, end) = window(&run);
        run.fs.keep_for_range(&start, &end, false);
        run.fs.keep_for_range(&start, &end, true);
        run.settle().await;
        run.settle().await;
        assert!(Path::new(&at).exists(), "{mode}: kept");
        let said = events.levels("were given up, and no batch is known to hold them");
        assert_eq!(said, [tracing::Level::WARN], "{mode}");
        append(&at, "three\n");
        run.settle().await;
        assert!(Path::new(&at).exists(), "{mode}: longer, and the same file");
        // Written over: a file of other content is not kept for it, though its
        // first page is of another length.
        std::fs::write(&at, "six\nten\neleven\ntwelve\n").unwrap();
        run.settle().await;
        assert!(!Path::new(&at).exists(), "{mode}: {:?}", run.fs.notices);
    }
}
