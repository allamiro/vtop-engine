//! A filesystem gives the inode number of a deleted file to the next new one.
//! That one can start with the same bytes, a header say, and is then read from
//! byte 0 all the same ([`super::is_the_one_read`]): its bytes are archived
//! under its own name. The file that was read, renamed, is still read on from
//! where its archive ends.
//!
//! No filesystem can be told to reuse a number at once, so the tests write it
//! into what the source remembers. `vtop-cli/tests/renamed_unlisted.rs` writes
//! it into the ledger, for the whole engine.

use super::tests::Events;
use super::*;
use crate::continuity::{can_be_the_one_seen, NO_BIRTH_TIME};

const MODES: [(&str, bool); 2] = [("lines", false), ("whole files", true)];

/// What the log line for a file that is not adopted has.
const NOT_IT: &str = "nothing shows that it is that file renamed";

/// What the log line has for a file whose times say that it is new.
const COMPARED: &str = "are compared with what was read";

/// The files `*.log` in a directory of their own, and what is read of them.
struct Logs {
    dir: tempfile::TempDir,
    whole: bool,
    delete: bool,
}

/// The path, the first and the last byte of a batch.
type Range = (String, u64, u64);

fn inode_at(path: &str) -> u64 {
    inode_of(&std::fs::metadata(path).unwrap()).unwrap()
}

fn rename(from: &str, to: &str, and_append: &str) {
    use std::io::Write;
    let mut file = std::fs::File::options().append(true).open(from).unwrap();
    file.write_all(and_append.as_bytes()).unwrap();
    std::fs::rename(from, to).unwrap();
}

impl Logs {
    fn new(whole: bool, delete: bool) -> Self {
        Self {
            dir: tempfile::tempdir().unwrap(),
            whole,
            delete,
        }
    }

    fn at(&self, name: &str) -> String {
        self.dir.path().join(name).display().to_string()
    }

    /// A process that reads them. It keeps no descriptor on a file, so that
    /// nothing holds the inode of a deleted one.
    fn source(&self) -> FileSource {
        let pattern = vec![self.at("*.log")];
        FileSource::with_mode(pattern, TelemetryFormat::Raw, self.delete, self.whole)
            .with_delete_quiet_period(Duration::ZERO)
            .with_hold_limits(0, Duration::from_secs(3600))
    }

    /// `text` at `a.log`, read to its end and committed by `fs`: its end
    /// marker.
    async fn archived(&self, fs: &mut FileSource, text: &str) -> ProgressMarker {
        let at = self.at("a.log");
        std::fs::write(&at, text).unwrap();
        let mut batches = read_all(fs).await;
        assert_eq!(batches.len(), 1, "the control");
        let (range, end) = batches.remove(0);
        assert_eq!(range, (at, 0, text.len() as u64), "the control");
        end
    }

    /// Delete what is at `a.log`, if the source did not, and write `text` to
    /// `name`: a new file. Its inode.
    fn deleted_and_new(&self, name: &str, text: &str) -> u64 {
        let _ = std::fs::remove_file(self.at("a.log"));
        // Not in the same tick of the filesystem's clock, which can be 10 ms.
        std::thread::sleep(Duration::from_millis(30));
        std::fs::write(self.at(name), text).unwrap();
        inode_at(&self.at(name))
    }

    /// `a.log` is renamed to `name`, or copied there and truncated.
    fn moved(&self, copied: bool, name: &str) {
        let (from, to) = (self.at("a.log"), self.at(name));
        if copied {
            std::fs::copy(&from, &to).unwrap();
            std::fs::write(&from, "").unwrap();
        } else {
            rename(&from, &to, "");
        }
    }

    /// The next process, seeded from the ledger's `row` as the engine does it,
    /// and the files it resumes.
    async fn start(&self, row: &CommittedFile) -> (FileSource, Vec<Recognised>) {
        let mut fs = self.source();
        fs.seed_committed_from(
            &row.path,
            row.archived.end_byte,
            row.archived.inode,
            row.observed_size,
            row.archived.content.clone(),
            row.archived.tail.clone(),
        );
        fs.seed_prefix_digest(&row.path, row.archived.end_byte, row.prefix.clone());
        fs.seed_ctime(&row.path, row.ctime);
        let Some(mut wanted) = fs.wanted_rows() else {
            return (fs, Vec::new());
        };
        wanted.keep([row.clone()]);
        let rows = LedgerRows::whole(&wanted.kept);
        let (recognised, again) = fs.recognise(&wanted, &rows).await;
        assert!(again.is_none());
        (fs, recognised)
    }
}

/// Passes over every file, each batch committed, until there is nothing more.
async fn read_all(fs: &mut FileSource) -> Vec<(Range, ProgressMarker)> {
    let mut batches = Vec::new();
    for _ in 0..4 {
        let sources = fs.discover_sources().await.unwrap();
        let report = fs
            .read_all_batch_candidates(&sources, 10_000, 1 << 20, Duration::ZERO)
            .await
            .unwrap();
        for outcome in report.outcomes {
            for read in outcome.result.unwrap_or_default() {
                if read.is_empty() {
                    continue;
                }
                let (path, start, _) = range_of(&read.progress_start);
                let (_, _, end) = range_of(&read.progress_end);
                fs.commit_progress(&read.progress_end).await.unwrap();
                batches.push(((path, start, end), read.progress_end));
            }
        }
    }
    batches
}

async fn ranges(fs: &mut FileSource) -> Vec<Range> {
    let batches = read_all(fs).await.into_iter();
    batches.map(|(range, _)| range).collect()
}

fn range_of(marker: &ProgressMarker) -> Range {
    let ProgressMarker::File {
        path,
        start_byte,
        end_byte,
        ..
    } = marker
    else {
        panic!("a file marker");
    };
    (path.clone(), *start_byte, *end_byte)
}

/// The ledger's row for the batch that ends at `end`.
fn row_of(end: &ProgressMarker) -> CommittedFile {
    let ProgressMarker::File {
        path,
        inode,
        end_byte,
        file_size,
        content_fingerprint,
        tail_fingerprint,
        prefix_digest,
        ctime,
        ..
    } = end
    else {
        panic!("a file marker");
    };
    let ctime = recorded_ctime(ctime.as_deref().expect("a ctime"));
    assert!(ctime.is_some());
    CommittedFile {
        path: path.clone(),
        archived: ArchivedEnd {
            inode: *inode,
            end_byte: *end_byte,
            content: content_fingerprint.clone(),
            tail: tail_fingerprint.clone(),
        },
        observed_size: Some(*file_size),
        prefix: prefix_digest.clone(),
        ctime,
    }
}

/// More than the first page and the one below the end.
fn long() -> String {
    (0..1_500).map(|n| format!("line {n}\n")).collect()
}

/// An archived file, and a new one that starts with all of its bytes.
fn alike() -> [(&'static str, String, String); 3] {
    let (header, ok) = ("day;count\n", "OK\n");
    [
        ("a header", header.into(), format!("{header}1;2\n")),
        ("the same content", ok.into(), ok.into()),
        ("whole pages", long(), long() + "more\n"),
    ]
}

/// The fault at a start: the row's file was deleted while no engine ran, and a
/// new one has its inode. It was resumed at the end of the row, as that file
/// renamed. With `delete_after_commit` nothing was ever resumed.
#[tokio::test]
async fn at_a_start_a_new_file_with_the_inode_of_a_deleted_one_is_read_from_its_start() {
    for (mode, whole) in MODES {
        for delete in [false, true] {
            for (what, old, new) in alike() {
                let case = format!("{mode}, delete {delete}, {what}");
                let logs = Logs::new(whole, delete);
                let mut row = row_of(&logs.archived(&mut logs.source(), &old).await);
                row.archived.inode = Some(logs.deleted_and_new("b.log", &new));
                let at = logs.at("b.log");
                assert!(row.archived.proves_at(Path::new(&at)), "{case}: control");

                let (events, _guard) = Events::capture();
                let (mut fs, recognised) = logs.start(&row).await;
                assert!(recognised.is_empty(), "{case}: {recognised:?}");
                let all = (at, 0, new.len() as u64);
                assert_eq!(ranges(&mut fs).await, [all], "{case}");
                let said = events.levels(NOT_IT);
                if delete {
                    assert!(said.is_empty(), "{case}");
                } else {
                    // By the recognition, and by the first read, which has the
                    // cursor of the old path.
                    assert_eq!(said, [tracing::Level::INFO; 2], "{case}");
                }
            }
        }
    }
}

/// The same while the engine runs: the old path is gone, or a third file has
/// it, and was read before the new one is.
#[tokio::test]
async fn a_new_file_with_the_inode_of_a_deleted_one_is_read_from_its_start() {
    for (mode, whole) in MODES {
        for delete in [false, true] {
            for replaced in [false, true] {
                for (what, old, new) in alike() {
                    let case = format!("{mode}, delete {delete}, replaced {replaced}, {what}");
                    let logs = Logs::new(whole, delete);
                    let mut fs = logs.source();
                    logs.archived(&mut fs, &old).await;
                    if replaced {
                        // Written beside it, so that it has another inode.
                        let next = logs.at("next");
                        std::fs::write(&next, "third\n").unwrap();
                        std::fs::rename(&next, logs.at("a.log")).unwrap();
                        let third = (logs.at("a.log"), 0, 6);
                        assert_eq!(ranges(&mut fs).await, [third], "{case}");
                        assert_eq!(fs.departed.len(), usize::from(!delete), "{case}: control");
                    }
                    let inode = logs.deleted_and_new("b.log", &new);
                    for known in &mut fs.departed {
                        known.inode = inode;
                    }
                    if let Some(cursor) = fs.cursors.get_mut(&logs.at("a.log")) {
                        if !replaced {
                            cursor.seen.as_mut().unwrap().inode = Some(inode);
                        }
                    }

                    let (events, _guard) = Events::capture();
                    let all = (logs.at("b.log"), 0, new.len() as u64);
                    assert_eq!(ranges(&mut fs).await, [all], "{case}");
                    let said = events.levels(NOT_IT);
                    assert_eq!(said.len(), usize::from(!delete), "{case}");
                }
            }
        }
    }
}

/// The same at the old path, where the position is the path's own, and where
/// bytes that are the same are archived under its name already. So it is read
/// from its start if it has others below that position. A file that was only
/// appended to keeps the position, although its ctime moves.
#[tokio::test]
async fn a_new_file_at_the_old_path_is_read_from_its_start() {
    let header = "day;count\n".to_owned();
    let changed = long().replace("line 700\n", "LINE 700\n");
    for (mode, whole) in MODES {
        for running in [true, false] {
            for (is_new, old, new) in [
                (true, long(), changed.clone()),
                (true, long(), long()),
                (true, header.clone(), header.clone()),
                (false, long(), long()),
                (false, header.clone(), header.clone()),
            ] {
                let (from, len) = (old.len() as u64, old.len() as u64 + 5);
                let has_others = old != new;
                let case = format!(
                    "{mode}, running {running}, new {is_new}, others {has_others}, {from} bytes"
                );
                let logs = Logs::new(whole, false);
                let mut fs = logs.source();
                let mut row = row_of(&logs.archived(&mut fs, &old).await);
                let at = logs.at("a.log");
                if is_new {
                    row.archived.inode = Some(logs.deleted_and_new("a.log", &(new + "more\n")));
                    let cursor = fs.cursors.get_mut(&at).unwrap();
                    cursor.seen.as_mut().unwrap().inode = row.archived.inode;
                } else {
                    std::thread::sleep(Duration::from_millis(30));
                    rename(&at, &at, "more\n");
                }
                if !running {
                    fs = logs.start(&row).await.0;
                }
                let (events, _guard) = Events::capture();
                let read = (at, if has_others { 0 } else { from }, len);
                assert_eq!(ranges(&mut fs).await, [read], "{case}");
                let said = events.levels("file replaced at the same inode (made at");
                assert_eq!(said.len(), usize::from(has_others), "{case}");
                let compared = events.levels(COMPARED).len();
                assert_eq!(compared, usize::from(is_new), "{case}");
            }
        }
    }
}

/// The same when a range of the new file is handed back before that file is read
/// at a start: what is committed of the old one does not cover it, and the read
/// that follows begins at byte 0. The three differ in one thing each: a line
/// between the pages, one in the last page, and the length, of which an old row
/// says nothing. What is committed of the file itself covers the range.
#[tokio::test]
async fn a_range_of_a_new_file_is_handed_back_whatever_is_committed_of_the_old_one() {
    let long = long();
    let from = long.len() as u64;
    let others = |line: &str| long.replace(line, &line.to_uppercase()) + "more\n";
    for (mode, whole) in MODES {
        for (what, new) in [
            ("a line between the pages", Some(others("line 700\n"))),
            ("a line in the last page", Some(others("line 1499\n"))),
            (
                "the length",
                Some(long.split_inclusive('\n').take(700).collect()),
            ),
            ("nothing", Some(others(""))),
            ("nothing, the file itself", None),
        ] {
            let case = format!("{mode}, another by {what}");
            let logs = Logs::new(whole, false);
            let mut row = row_of(&logs.archived(&mut logs.source(), &long).await);
            let at = logs.at("a.log");
            if let Some(new) = &new {
                row.archived.inode = Some(logs.deleted_and_new("a.log", new));
            } else {
                rename(&at, &at, "more\n");
            }
            match what {
                "a line in the last page" => row.ctime = None,
                "the length" => {
                    row.archived.tail = None;
                    (row.observed_size, row.prefix, row.ctime) = (Some(0), None, None);
                }
                _ => {}
            }
            // The range is the second line, or the whole file.
            let mut reader = logs.source();
            let sources = reader.discover_sources().await.unwrap();
            let mut range = None;
            for _ in 0..if whole { 1 } else { 2 } {
                let read = reader
                    .read_batch_candidates(&sources[0], 1, 1 << 20, Duration::ZERO)
                    .await
                    .unwrap()
                    .remove(0);
                range = Some(read.progress_start);
            }
            let range = range.unwrap();
            let start = if whole { 0 } else { "line 0\n".len() as u64 };
            assert_eq!(range_of(&range), (at.clone(), start, start), "{case}");

            let (mut fs, _) = logs.start(&row).await;
            fs.replay_from_marker(&range).await.unwrap();
            let is_committed = what.starts_with("nothing");
            let goes_on = if is_committed { from } else { start };
            let position = fs.read_position(&range);
            assert_eq!(position, Some(i128::from(goes_on)), "{case}");
            let len = std::fs::metadata(&at).unwrap().len();
            let read = (at, if is_committed { from } else { 0 }, len);
            assert_eq!(ranges(&mut fs).await, [read], "{case}");
        }
    }
}

/// The file itself at its path, whose times say that it is a new one: it was
/// made while the clock was ahead, read after that was set back, and changed
/// once it had passed that time again. It is read on if it has the bytes that
/// were read. With others, or where those are not known, it is read from its
/// start. Without a digest they are known of a file that one page holds.
#[tokio::test]
async fn a_file_is_read_on_at_its_path_after_the_clock_was_set_back() {
    let short = "one\ntwo\n".to_owned();
    for (mode, whole) in MODES {
        for running in [true, false] {
            for (old, has_others, has_digest) in [
                (long(), false, true),
                (long(), true, true),
                (long(), false, false),
                (short.clone(), false, true),
                (short.clone(), false, false),
                (short.clone(), true, false),
            ] {
                let is_short = old == short;
                let case = format!(
                    "{mode}, running {running}, others {has_others}, digest {has_digest}, short \
                     {is_short}"
                );
                let logs = Logs::new(whole, false);
                let mut fs = logs.source();
                let mut row = row_of(&logs.archived(&mut fs, &old).await);
                let at = logs.at("a.log");
                let born = continuity::born(&std::fs::File::open(&at).unwrap()).unwrap();
                row.ctime = Some(born - Duration::from_secs(3_600));
                let from = old.len() as u64;
                if has_others {
                    // In place: the inode and the time it was made stay.
                    let changed = old.replace("line 700\n", "LINE 700\n");
                    let changed = changed.replace("two\n", "TWO\n");
                    assert_ne!(changed, old, "{case}: the control");
                    std::fs::write(&at, changed + "more\n").unwrap();
                } else {
                    rename(&at, &at, "more\n");
                }
                if !has_digest {
                    row.prefix = None;
                    fs.cursors.get_mut(&at).unwrap().prefix = None;
                }
                if running {
                    fs.seed_ctime(&at, row.ctime);
                } else {
                    fs = logs.start(&row).await.0;
                }

                let (events, _guard) = Events::capture();
                let is_it = (has_digest || is_short) && !has_others;
                // Its first page alone tells a short one with other bytes.
                let is_asked = !(is_short && has_others);
                let read = (at.clone(), if is_it { from } else { 0 }, from + 5);
                assert_eq!(ranges(&mut fs).await, [read], "{case}");
                rename(&at, &at, "last\n");
                let last = (at, from + 5, from + 10);
                assert_eq!(ranges(&mut fs).await, [last], "{case}");
                let said = events.levels("file replaced at the same inode (made at");
                assert_eq!(said.len(), usize::from(is_asked && !is_it), "{case}");
                let compared = events.levels(COMPARED).len();
                let is_known = is_asked && (has_digest || is_short);
                assert_eq!(compared, usize::from(is_known), "{case}: once");
            }
        }
    }
}

/// While the read itself fails the cursor stays as it was, and every pass asks
/// again. The file is compared once.
#[tokio::test]
async fn a_file_is_compared_once_though_its_read_fails_in_every_pass() {
    for (mode, whole) in MODES {
        let logs = Logs::new(whole, false);
        let mut fs = logs.source();
        logs.archived(&mut fs, &long()).await;
        let at = logs.at("a.log");
        let born = continuity::born(&std::fs::File::open(&at).unwrap()).unwrap();
        fs.seed_ctime(&at, Some(born - Duration::from_secs(3_600)));
        // More than one read may have.
        rename(&at, &at, &("x".repeat(2 << 20) + "\n"));
        let (events, _guard) = Events::capture();
        for _ in 0..2 {
            assert!(ranges(&mut fs).await.is_empty(), "{mode}");
        }
        assert_eq!(events.levels(COMPARED), [tracing::Level::INFO], "{mode}");
        assert!(events.levels("file replaced").is_empty(), "{mode}");
    }
}

/// What is known of the times of a file that is renamed.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Known {
    All,
    NoBirth,
    /// The row was written before the marker had one.
    NoCtime,
    /// The clock was set back after the file was read, and the rename gave the
    /// file an earlier ctime than it had.
    SetBack,
}

/// The archived file itself, renamed, is read on from where its archive ends.
/// Where the times do not say that it is that one, it is if its first page was
/// a full one. One that had less is read again.
#[tokio::test]
async fn a_renamed_file_is_resumed_as_far_as_it_is_known_to_be_the_one_read() {
    for (mode, whole) in MODES {
        for running in [true, false] {
            for (old, full_page) in [("one\ntwo\n".to_owned(), false), (long(), true)] {
                for known in [Known::All, Known::NoBirth, Known::NoCtime, Known::SetBack] {
                    let case = format!("{mode}, running {running}, {known:?}, {full_page}");
                    let logs = Logs::new(whole, false);
                    let (at, renamed) = (logs.at("a.log"), logs.at("b.log"));
                    let mut fs = logs.source();
                    let mut row = row_of(&logs.archived(&mut fs, &old).await);
                    match known {
                        Known::All | Known::NoBirth => {}
                        Known::NoCtime => row.ctime = None,
                        Known::SetBack => row.ctime = Some(Utc::now() + Duration::from_secs(3600)),
                    }
                    rename(&at, &renamed, "three\n");
                    NO_BIRTH_TIME.set(known == Known::NoBirth);
                    let resumed = match known {
                        Known::All => true,
                        Known::NoBirth | Known::NoCtime => full_page,
                        Known::SetBack => false,
                    };
                    if running {
                        fs.seed_ctime(&at, row.ctime);
                    } else {
                        let recognised;
                        (fs, recognised) = logs.start(&row).await;
                        assert_eq!(recognised.len(), usize::from(resumed), "{case}");
                    }
                    let read = ranges(&mut fs).await;
                    NO_BIRTH_TIME.set(false);
                    let archived = old.len() as u64;
                    let from = if resumed { archived } else { 0 };
                    assert_eq!(read, [(renamed, from, archived + 6)], "{case}");
                }
            }
        }
    }
}

/// A file renamed twice before it is read again: what the first rename was
/// recognised by carries to the second. So it is for a copy that is renamed.
#[tokio::test]
async fn a_file_renamed_again_after_a_start_is_resumed() {
    for (mode, whole) in MODES {
        for copied in [false, true] {
            let logs = Logs::new(whole, false);
            let row = row_of(&logs.archived(&mut logs.source(), "one\ntwo\n").await);
            logs.moved(copied, "b.log");
            let (mut fs, recognised) = logs.start(&row).await;
            assert_eq!(recognised.len(), 1, "{mode}, copied {copied}");
            rename(&logs.at("b.log"), &logs.at("c.log"), "three\n");
            let rest = (logs.at("c.log"), 8, 14);
            assert_eq!(ranges(&mut fs).await, [rest], "{mode}, copied {copied}");
        }
    }
}

/// What a start recognised is archived under the earlier name. A new file that
/// is given the inode later, and has the two pages, is another one: nothing of
/// it is archived there, or what is missing of it would be passed over.
#[tokio::test]
async fn what_a_start_recognised_does_not_stand_for_a_new_file_with_the_inode() {
    let (old, new) = (
        long(),
        long().replace("line 700\n", "LINE 700\n") + "more\n",
    );
    for (mode, whole) in MODES {
        for copied in [false, true] {
            let case = format!("{mode}, copied {copied}");
            let logs = Logs::new(whole, false);
            let row = row_of(&logs.archived(&mut logs.source(), &old).await);
            logs.moved(copied, "b.log");
            let (mut fs, recognised) = logs.start(&row).await;
            assert_eq!(recognised.len(), 1, "{case}");
            for is_new in [false, true] {
                let at = logs.at("b.log");
                if is_new {
                    std::fs::remove_file(&at).unwrap();
                    std::thread::sleep(Duration::from_millis(30));
                    std::fs::write(&at, &new).unwrap();
                } else {
                    std::fs::write(&at, old.clone() + "more\n").unwrap();
                }
                let (range, end) = read_all(&mut fs).await.remove(0);
                let from = if is_new { 0 } else { old.len() as u64 };
                assert_eq!(range.1, from, "{case}: the control");
                // Not every filesystem gives the number away again at once.
                let noted = fs.resumed.get_mut(&at).unwrap();
                if let ProgressMarker::File { inode, .. } = noted {
                    *inode = Some(inode_at(&at));
                }
                let reached = fs.reach_range(&end, &end).await;
                let Some(Reached::Same(file)) = reached else {
                    panic!("{case}: {reached:?}");
                };
                let stands = file.resumed().unwrap().is_some();
                assert_eq!(stands, !is_new, "{case}, new {is_new}");
            }
        }
    }
}

/// The same while the engine runs, without a byte read under the second name.
#[tokio::test]
async fn a_file_renamed_twice_while_the_engine_runs_is_resumed() {
    for (mode, whole) in MODES {
        let logs = Logs::new(whole, false);
        let mut fs = logs.source();
        logs.archived(&mut fs, "one\ntwo\n").await;
        rename(&logs.at("a.log"), &logs.at("b.log"), "");
        assert!(ranges(&mut fs).await.is_empty(), "{mode}");
        rename(&logs.at("b.log"), &logs.at("c.log"), "three\n");
        let rest = (logs.at("c.log"), 8, 14);
        assert_eq!(ranges(&mut fs).await, [rest], "{mode}");
    }
}

/// Recovery commits the VERIFIED batch of a file that is renamed before the
/// first read: the marker's own ctime is what that read is told by.
#[tokio::test]
async fn a_file_renamed_after_recovery_committed_its_batch_is_resumed() {
    for (mode, whole) in MODES {
        let logs = Logs::new(whole, false);
        let end = logs.archived(&mut logs.source(), "one\ntwo\n").await;
        let mut fs = logs.source();
        fs.commit_progress(&end).await.unwrap();
        rename(&logs.at("a.log"), &logs.at("b.log"), "three\n");
        let rest = (logs.at("b.log"), 8, 14);
        assert_eq!(ranges(&mut fs).await, [rest], "{mode}");
    }
}

/// A plain copy beside its original is a source of its own. That the original
/// still holds what was archived is told by the pages alone, whatever is known
/// of the times: with a doubt there the copy would be skipped to its end.
#[tokio::test]
async fn a_plain_copy_is_read_whole_where_no_file_has_a_birth_time() {
    for (mode, whole) in MODES {
        let logs = Logs::new(whole, false);
        let mut row = row_of(&logs.archived(&mut logs.source(), "one\ntwo\n").await);
        row.ctime = None;
        std::fs::copy(logs.at("a.log"), logs.at("b.log")).unwrap();
        NO_BIRTH_TIME.set(true);
        let (mut fs, recognised) = logs.start(&row).await;
        let read = ranges(&mut fs).await;
        NO_BIRTH_TIME.set(false);
        assert!(recognised.is_empty(), "{mode}: {recognised:?}");
        assert_eq!(read, [(logs.at("b.log"), 0, 8)], "{mode}");
    }
}

/// The rule itself.
#[test]
fn a_file_born_after_the_read_or_unchanged_since_before_it_is_another_one() {
    let at = |secs| DateTime::from_timestamp(secs, 5);
    let page = ContentFingerprint::of(long().as_bytes()).unwrap();
    let less = ContentFingerprint::of(&long().as_bytes()[..ContentFingerprint::MAX_LEN - 1]);
    let less = less.unwrap();
    assert_eq!(page.len, ContentFingerprint::MAX_LEN as u64);
    for (born, changed, seen, same) in [
        (at(10), at(30), at(20), true),
        // Written and read within one tick, and not touched since.
        (at(20), at(20), at(20), true),
        (at(21), at(30), at(20), false),
        (at(10), at(19), at(20), false),
        (at(30), at(19), at(20), false),
    ] {
        for content in [&page, &less] {
            let is = can_be_the_one_seen(born, changed, seen, content);
            assert_eq!(is, same, "{born:?} {changed:?} {seen:?}");
        }
    }
    for (born, changed, seen) in [
        (None, at(30), at(20)),
        (at(10), None, at(20)),
        (at(10), at(30), None),
        (None, None, None),
        // The time 0 is no birth time.
        (at(0), at(30), at(20)),
        (at(0), at(19), at(20)),
    ] {
        assert!(can_be_the_one_seen(born, changed, seen, &page));
        assert!(!can_be_the_one_seen(born, changed, seen, &less));
    }
    let first = DateTime::from_timestamp(1, 0);
    assert!(can_be_the_one_seen(first, first, first, &less));
}

/// And the rule for a file at its old path and for a range of it: a clock that
/// was set back is seen only until it has passed the time the file was made.
#[test]
fn a_file_is_surely_new_only_if_no_clock_was_set_back() {
    let at = |secs| DateTime::from_timestamp(secs, 5).unwrap();
    for (born, changed, seen, new) in [
        (21, 30, 20, true),
        (21, 21, 20, true),
        (20, 30, 20, false),
        (10, 30, 20, false),
        // Made while the clock was ahead, and changed after it was set back.
        (30, 25, 20, false),
        // And once it had passed that time again: as a new file looks.
        (30, 31, 20, true),
        // The time 0 is no birth time.
        (0, 30, -5, false),
    ] {
        let is = continuity::is_born_after(at(born), at(changed), at(seen));
        assert_eq!(is, new, "{born} {changed} {seen}");
    }
}

/// The filesystems the tests run on have birth times: a rename and a write
/// leave them alone, and they are of the clock the ctime is of.
#[test]
fn a_file_has_a_birth_time_that_a_rename_keeps() {
    let logs = Logs::new(false, false);
    let (at, renamed) = (logs.at("a.log"), logs.at("b.log"));
    std::fs::write(&at, "one\n").unwrap();
    let born = |path: &str| continuity::born(&std::fs::File::open(path).unwrap());
    let ctime = |path: &str| ctime_at(&std::fs::metadata(path).unwrap()).unwrap();
    let made = born(&at).expect("a birth time");
    assert!(made <= ctime(&at));
    assert!((Utc::now() - made).num_seconds().abs() < 60);
    std::thread::sleep(Duration::from_millis(30));
    rename(&at, &renamed, "two\n");
    assert_eq!(born(&renamed), Some(made));
    assert!(made < ctime(&renamed));
    // A filesystem that has none.
    #[cfg(target_os = "linux")]
    assert_eq!(born("/proc/self/stat"), None);
}

/// What the rule stands on: a filesystem that gives the number of a deleted
/// file to a new one gives that a birth time of its own. Another test can take
/// the number first, so more than one file is deleted.
#[cfg(target_os = "linux")]
#[test]
fn a_reused_inode_number_comes_with_a_new_birth_time() {
    let logs = Logs::new(false, false);
    let born = |path: &str| continuity::born(&std::fs::File::open(path).unwrap());
    for attempt in 0..20 {
        let old = logs.at("old");
        std::fs::write(&old, "one\n").unwrap();
        if born(&old).is_none() {
            eprintln!("skipped: this filesystem gives no birth time");
            return;
        }
        let inode = inode_at(&old);
        let seen = ctime_at(&std::fs::metadata(&old).unwrap()).unwrap();
        std::fs::remove_file(&old).unwrap();
        // Not in the same tick of the filesystem's clock, which can be 10 ms.
        std::thread::sleep(Duration::from_millis(30));
        for n in 0..50 {
            let new = logs.at(&format!("{attempt}.{n}"));
            std::fs::write(&new, "one\n").unwrap();
            if inode_at(&new) == inode {
                assert!(born(&new).unwrap() > seen, "{new}");
                eprintln!("checked: inode {inode} was given to a new file");
                return;
            }
        }
    }
    eprintln!("skipped: this filesystem did not reuse the number of a deleted file");
}
