//! A failed range whose file was replaced or cut before it was read again: it is
//! named and counted by the pass, or the start, that finds the other file, and
//! not a pass or a start later. One that was read again before that is not named.

use super::*;
use crate::engine::owed::{not_there, LOOKS};

/// `marker`, of the bytes `from..to`.
fn over(marker: &ProgressMarker, (from, to): (u64, u64)) -> ProgressMarker {
    let mut marker = marker.clone().with_prefix_digest(None);
    match &mut marker {
        ProgressMarker::File {
            start_byte,
            end_byte,
            ..
        }
        | ProgressMarker::SyslogSpool {
            start_byte,
            end_byte,
            ..
        } => (*start_byte, *end_byte) = (from, to),
        ProgressMarker::Kafka { .. } => panic!("no bytes: {marker:?}"),
    }
    marker
}

/// `marker` with another page below its end, and of a file made at another time.
fn of_another(marker: ProgressMarker) -> ProgressMarker {
    let mut marker = marker.with_born(Some("2020-01-01T00:00:00+00:00".into()));
    if let ProgressMarker::File {
        tail_fingerprint, ..
    } = &mut marker
    {
        *tail_fingerprint = Some(ContentFingerprint {
            len: ContentFingerprint::MAX_LEN as u64,
            sha256: "0".repeat(64),
        });
    }
    marker
}

impl Rig {
    /// The row of the one failed batch becomes one row for each of `ranges`. No
    /// engine runs.
    async fn split_failed_row(
        &self,
        like: &BatchRecord,
        ranges: impl Iterator<Item = (u64, u64)>,
        change: impl Fn(usize, ProgressMarker) -> ProgressMarker,
    ) {
        let bytes = std::fs::read(self.path(APP)).unwrap();
        let with_page = |mut marker: ProgressMarker, to: u64| {
            if let ProgressMarker::File {
                tail_fingerprint, ..
            } = &mut marker
            {
                *tail_fingerprint = ContentFingerprint::of_tail(&bytes[..to as usize]);
            }
            marker
        };
        let ledger = self.cfg.resolve_state_store().unwrap();
        let wait = Duration::from_secs(30);
        let store = connect_state_store_with_deadline(ledger.expose_secret(), wait)
            .await
            .unwrap();
        let created = chrono::DateTime::parse_from_rfc3339(&like.created_at).unwrap();
        for (nth, (from, to)) in ranges.enumerate() {
            let start = with_page(over(&like.progress_start, (from, from)), from);
            let end = with_page(over(&like.progress_end, (from, to)), to);
            let at = created + chrono::Duration::milliseconds(1 + nth as i64);
            let row = BatchRecord {
                batch_id: format!("part-{nth:04}"),
                state: BatchState::Batching,
                progress_start: change(nth, start),
                progress_end: change(nth, end),
                object_uri: None,
                object_sha256: None,
                created_at: at.to_rfc3339(),
                ..like.clone()
            };
            store.save_batch_state(&row).await.unwrap();
        }
        change_ledger(
            &self.cfg,
            format!(
                "UPDATE batches SET state = 'replay_required' WHERE batch_id LIKE 'part-%'; \
             UPDATE batches SET state = 'superseded' WHERE batch_id = '{}';",
                like.batch_id
            ),
        )
        .await;
    }

    /// What `process-once` counts as given up by its passes.
    fn given_up(&mut self) -> usize {
        let source_type = self.source.source_type();
        self.engine().ranges_given_up(&source_type)
    }

    /// The file is deleted and made again, with `new` in it: with the inode number of
    /// the old one if `is_same`, or else with another one.
    fn replace(&self, new: &[u8], is_same: bool) {
        use std::os::unix::fs::MetadataExt;
        let path = self.path(APP);
        // Beside it, where a filesystem looks for a free number first. No engine reads
        // while this runs, and no pattern matches these names.
        let made = |nth: usize| self.path(&format!("made-{nth}"));
        let had = std::fs::metadata(&path).unwrap().ino();
        if !is_same {
            // Both are there at once.
            std::fs::write(made(0), new).unwrap();
            std::fs::remove_file(&path).unwrap();
            std::fs::rename(made(0), &path).unwrap();
            assert_ne!(std::fs::metadata(&path).unwrap().ino(), had);
            return;
        }
        std::fs::remove_file(&path).unwrap();
        // The file of a test that runs beside this one can have it for a while.
        let until = Instant::now() + Duration::from_secs(120);
        let mut is_there = false;
        while !is_there {
            assert!(
                Instant::now() < until,
                "no new file gets the inode number {had} of the deleted one, so this case is not \
                 tested. The temporary directory has to be on a filesystem that gives a number \
                 again, as ext4 and xfs do, and not on tmpfs or btrfs"
            );
            // In another tick of the file system's clock.
            std::thread::sleep(Duration::from_millis(20));
            for nth in 0..64 {
                std::fs::write(made(nth), new).unwrap();
                if std::fs::metadata(made(nth)).unwrap().ino() == had {
                    std::fs::rename(made(nth), &path).unwrap();
                    is_there = true;
                    break;
                }
            }
            for nth in 0..64 {
                let _ = std::fs::remove_file(made(nth));
            }
        }
    }
}

/// Whether a new file has the inode number of the deleted one: both cases, where the
/// system has both. The filesystem of macOS never gives a number again.
const HAS_ITS_NUMBER: &[bool] = if cfg!(target_os = "linux") {
    &[true, false]
} else {
    &[false]
};

/// What was told. A file that is not held open is named when a file with another inode
/// number is at its path: more may have been written to it. That is no word about the
/// failed range, and with the same number (`is_same`) it is not said.
fn told_of_the_range(heard: &Heard, is_same: bool) -> BTreeSet<Told> {
    let mut told = heard.told.clone();
    if !is_same {
        told.remove(&Told::LeftBehind);
    }
    told
}

/// No descriptor is held on the file, so nothing can bring the range back. The
/// pass that finds the other file said of it that nothing is lost, or, of a whole
/// file, nothing at all, and only the next start named it.
#[tokio::test]
async fn a_failed_range_is_named_by_the_pass_that_finds_its_file_replaced() {
    for source in FILES {
        let made_again = HAS_ITS_NUMBER
            .iter()
            .map(|is_same| ("made again", *is_same));
        let others = ["written over", "written over below", "cut"].map(|how| (how, true));
        for (how, is_same) in made_again.chain(others) {
            if how == "written over below" && source == Source::SyslogSpool {
                // The gap of `RewrittenKeepingFirstPage`: it is read on.
                continue;
            }
            let at = format!("{source:?}, {how}, same number: {is_same}");
            let tag = format!("owed-replaced-{}-{is_same}", how.replace(' ', "-"));
            let mut rig = rig(source, &tag, 1_000).await;
            rig.hold_no_file();
            rig.write_lines(APP, "page", 42, 100).await;
            let page = std::fs::read(rig.path(APP)).unwrap();
            assert!(page.len() > ContentFingerprint::MAX_LEN);
            rig.write(APP, "old", 4).await;
            rig.settle().await;
            rig.write(APP, "failed", 2).await;
            rig.fail_batches(1, None).await;
            let first = rig.heard();
            assert!(first.is_nothing(), "{at}: the control: {first:?}");
            let len = std::fs::metadata(rig.path(APP)).unwrap().len();
            match how {
                "made again" => rig.replace(&page, is_same),
                "written over below" => std::fs::write(rig.path(APP), &page).unwrap(),
                _ => std::fs::write(rig.path(APP), "").unwrap(),
            }
            match how {
                "cut" => {}
                "written over" => rig.write_lines(APP, "fresh", 50, 100).await,
                _ => rig.write(APP, "fresh", 8).await,
            }
            let is_longer = std::fs::metadata(rig.path(APP)).unwrap().len() > len;
            assert_eq!(is_longer, how != "cut", "{at}: the control");

            let _ = rig.pass(true).await;
            let heard = rig.heard();
            assert_eq!(heard.refused, 1, "{at}: {heard:?}");
            let told = BTreeSet::from([Told::GivenUp, Told::ReadFromStart]);
            assert_eq!(told_of_the_range(&heard, is_same), told, "{at}: {heard:?}");
            assert!(heard.other.is_empty(), "{at}: {heard:?}");
            assert_eq!(times(&rig, "nothing is lost"), 0, "{at}");
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, ["failed"], "{at}");
            assert!(rig.heard().is_nothing(), "{at}: once");
            assert_eq!(rig.given_up(), 1, "{at}");
            for start in 1..=2 {
                rig.restart().await;
                rig.settle().await;
                assert_eq!(rig.refused(), 1 + start, "{at}: start {start}");
                // Those are in the summary of the start.
                assert_eq!(rig.given_up(), 0, "{at}: start {start}");
            }
        }
    }
}

/// The file source holds the file of a failed range open. When that is renamed or
/// removed after the hand-back, whether or not another one is at the path, the
/// range is read through the descriptor: nothing is named as lost or counted, then
/// or at the next start.
#[tokio::test]
async fn a_failed_range_of_a_file_that_is_held_open_is_read_and_not_named() {
    for source in [Source::File, Source::WholeFile] {
        for is_removed in [false, true] {
            for has_new_file in [false, true] {
                let at = format!("{source:?}, removed: {is_removed}, new file: {has_new_file}");
                let tag = format!("owed-held-{is_removed}-{has_new_file}");
                let mut rig = rig(source, &tag, 1_000).await;
                rig.write_lines(APP, "archived", 50, 100).await;
                rig.settle().await;
                rig.write(APP, "failed", 2).await;
                rig.fail_batches(1, None).await;
                if is_removed {
                    std::fs::remove_file(rig.path(APP)).unwrap();
                } else {
                    rotate(&rig.path(APP));
                }
                if has_new_file {
                    rig.write(APP, "fresh", 8).await;
                }
                rig.settle().await;
                rig.assert_once(&at).await;
                for start in 0..=2 {
                    if start > 0 {
                        // Nothing may be at the path.
                        rig.stop();
                        rig.start().await;
                        rig.settle().await;
                    }
                    let heard = rig.heard();
                    assert_eq!(rig.refused(), 0, "{at}: start {start}: {heard:?}");
                    let is_named = heard.told.contains(&Told::GivenUp);
                    assert!(!is_named, "{at}: start {start}: {heard:?}");
                }
                // A file that is there under another name can have more to read, so
                // each start looks at it again for its row, and leaves that open.
                let open = usize::from(!is_removed);
                assert_eq!(rig.failed_rows().await, open, "{at}");
            }
        }
    }
}

/// The file is cut in place, a pass sees that, and then it is written again past
/// the range, with the same first page: the running engine names the range once.
/// Every start names that of a file again. The rows of a spool cannot tell it from
/// one that only grew, so a start closes its row: what the running engine said is
/// all there is.
#[tokio::test]
async fn a_failed_range_of_a_file_that_is_cut_and_grows_again_is_named_once() {
    for source in FILES {
        for same_page in [true, false] {
            let at = format!("{source:?}, the same first page: {same_page}");
            let mut rig = rig(source, &format!("owed-cut-grown-{same_page}"), 1_000).await;
            rig.hold_no_file();
            rig.write_lines(APP, "page", 42, 100).await;
            let page = std::fs::read(rig.path(APP)).unwrap();
            assert!(page.len() > ContentFingerprint::MAX_LEN);
            rig.write(APP, "old", 4).await;
            rig.settle().await;
            rig.write(APP, "failed", 2).await;
            rig.fail_batches(1, None).await;
            assert!(rig.heard().is_nothing(), "{at}: the control");
            let to = std::fs::metadata(rig.path(APP)).unwrap().len();

            std::fs::write(rig.path(APP), "").unwrap();
            rig.write(APP, "early", 1).await;
            let _ = rig.pass(true).await;
            let heard = rig.heard();
            assert_eq!(heard.refused, 1, "{at}: {heard:?}");
            assert!(heard.told.contains(&Told::GivenUp), "{at}: {heard:?}");
            assert_eq!(times(&rig, "nothing is lost"), 0, "{at}");

            if same_page {
                std::fs::write(rig.path(APP), &page).unwrap();
            }
            rig.write_lines(APP, "fresh", 50, 100).await;
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, ["failed"], "{at}");
            let heard = rig.heard();
            assert_eq!(heard.refused, 0, "{at}: once: {heard:?}");
            let ends = rig.committed_ranges().await;
            let is_past = ends.iter().any(|(_, end)| *end >= i128::from(to));
            assert!(is_past, "{at}: the control: {ends:?}");
            let is_closed = source == Source::SyslogSpool && same_page;
            for start in 1..=2 {
                rig.restart().await;
                rig.settle().await;
                let counted = if is_closed { 1 } else { 1 + start };
                assert_eq!(rig.refused(), counted, "{at}: start {start}");
            }
            assert_eq!(rig.failed_rows().await, usize::from(!is_closed), "{at}");
        }
    }
}

/// Batches of the old file and of the new one fail in one pass. The source takes one
/// position for a path, that of the oldest batch. If the new file has other bytes
/// below that one, or is a spool, it refuses. If it has the same ones, it takes the
/// position, and the read from there finds that the file is another one. The range of
/// the old one is named, and not read from the new one. With another inode number the
/// two are told apart by that.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_range_that_fails_with_one_of_the_new_file_is_named() {
    for (source, same_below) in [
        (Source::File, false),
        (Source::File, true),
        (Source::SyslogSpool, false),
    ] {
        let at = format!("{source:?}, the same bytes below it: {same_below}");
        let mut rig = rig(source, &format!("owed-both-failed-{same_below}"), 2).await;
        rig.hold_no_file();
        rig.write_lines(APP, "page", 2, 2_100).await;
        let mut page = std::fs::read(rig.path(APP)).unwrap();
        assert!(page.len() > ContentFingerprint::MAX_LEN);
        let last = page.len() - 1;
        if !same_below {
            // The first page is the same, and what follows is not: a batch with the
            // content of an archived one is taken for it, and does not fail.
            page[ContentFingerprint::MAX_LEN..last].fill(b'y');
        }
        rig.settle().await;
        rig.store.gates.lock().unwrap().clear();
        let gate = rig.store.gate("");
        // One of the old file, and of the new one those that are not archived yet.
        let of_the_new = if same_below { 1 } else { 2 };
        for _ in 0..1 + of_the_new {
            rig.store.refuse_once("");
        }
        rig.write(APP, "failed", 2).await;
        rig.passes_until("the range is on the wire", |rows| rows.len() == 2)
            .await;
        rig.replace(&page, true);
        if !same_below {
            // The second line is the only one that is not of the old file.
            let line = String::from_utf8(page[2_100..last].to_vec()).unwrap();
            rig.written.push(("page", line));
        }
        // It is longer than the old one was.
        rig.write_lines(APP, "fresh", 2, 100).await;
        rig.passes_until("the new file is on the wire", |rows| rows.len() == 4)
            .await;
        rig.heard();
        gate.add_permits(1_000_000);
        // All of them have ended before the engine looks.
        let until = Instant::now() + Duration::from_secs(60);
        let has_ended = |batch: &InFlight| match &batch.task {
            Some(task) => task.is_finished(),
            None => true,
        };
        while !rig.engine().inflight.values().flatten().all(has_ended) {
            assert!(Instant::now() < until, "{at}: they did not end");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(rig.failed_rows().await, 1 + of_the_new, "{at}: the control");
        let _ = rig.pass(false).await;
        let heard = rig.heard();
        assert_eq!(heard.refused, 1, "{at}: {heard:?}");
        assert!(heard.told.contains(&Told::GivenUp), "{at}: {heard:?}");
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, ["failed"], "{at}");
        assert!(rig.heard().is_nothing(), "{at}: once");
        assert_eq!(rig.given_up(), 1, "{at}");
        for start in 1..=2 {
            rig.restart().await;
            rig.settle().await;
            assert_eq!(rig.refused(), 1 + start, "{at}: start {start}");
        }
    }
}

/// The range was read again and is on the wire, or in a buffer, when its file is
/// replaced: it is archived, and no line and no count says that it is lost. A pass
/// can find the new file empty, and then the buffer is not ended there.
#[tokio::test]
async fn a_range_read_again_before_its_file_was_replaced_is_not_named() {
    for source in FILES {
        let how = [(false, false), (true, false), (true, true)];
        let how = how
            .iter()
            .flat_map(|how| HAS_ITS_NUMBER.iter().map(move |same| (*how, *same)));
        for ((buffered, seen_empty), is_same) in how {
            if buffered && source != Source::WholeFile {
                // Lines are cut at the end of the range, and sealed there.
                continue;
            }
            let at = format!(
                "{source:?}, buffered: {buffered}, seen empty: {seen_empty}, same number: {is_same}"
            );
            // What is read of a whole file at once is one record.
            let is_sealed = source == Source::WholeFile && !buffered;
            let lines = if is_sealed { 1 } else { 100 };
            let tag = format!("owed-in-time-{buffered}-{seen_empty}-{is_same}");
            let mut rig = rig(source, &tag, lines).await;
            rig.hold_no_file();
            rig.write(APP, "failed", 2).await;
            rig.fail_batches(1, None).await;
            rig.heard();
            rig.store.gates.lock().unwrap().clear();
            let gate = rig.store.gate("");
            if buffered {
                rig.pass_unforced().await;
                let engine = rig.engine();
                let has_it = engine.pending.values().any(|buffer| !buffer.is_empty());
                assert!(has_it, "{at}: the control");
                assert!(!engine.recorded.is_empty(), "{at}: the control");
            } else {
                rig.passes_until("it is read again", |rows| rows.len() == 2)
                    .await;
            }
            rig.replace(b"", is_same);
            if seen_empty {
                rig.pass_unforced().await;
            }
            rig.write(APP, "fresh", 8).await;
            gate.add_permits(1_000_000);
            rig.settle().await;
            rig.assert_once(&at).await;
            let heard = rig.heard();
            assert_eq!(heard.refused, 0, "{at}: {heard:?}");
            assert_eq!(
                told_of_the_range(&heard, is_same),
                BTreeSet::from([Told::ReadFromStart]),
                "{at}: {heard:?}"
            );
        }
    }
}

/// Two failed ranges are read again and archived as one: a whole file is read to
/// its end. The upper one is not waited for any more, and is not named when the
/// file is replaced after that.
#[tokio::test]
async fn a_range_archived_under_another_cut_is_not_named() {
    let mut rig = rig(Source::WholeFile, "owed-another-cut", 100).await;
    rig.write(APP, "failed", 4).await;
    rig.fail_batches(1, None).await;
    let like = rig.row_of(0, BatchState::ReplayRequired).await;
    rig.stop();
    let halves = [(0, 40), (40, 80)];
    rig.split_failed_row(&like, halves.into_iter(), |_, marker| marker)
        .await;
    rig.start().await;
    rig.hold_no_file();
    let _ = rig.pass(true).await;
    assert_eq!(rig.committed_ranges().await, [(0, 80)], "the control");
    assert_eq!(rig.failed_rows().await, 2, "the control");
    rig.heard();
    rig.replace(b"", HAS_ITS_NUMBER[0]);
    rig.write(APP, "fresh", 8).await;
    rig.settle().await;
    let heard = rig.heard();
    assert_eq!(heard.refused, 0, "{heard:?}");
    assert!(!heard.told.contains(&Told::GivenUp), "{heard:?}");
    rig.assert_once("another cut").await;
}

/// 1,000 failed ranges of one path, of files made at two times: all but one are
/// of the file that is gone. Each of them is named once, and a start looks for a
/// file about as often as there are ranges, whichever file the lowest is of.
#[tokio::test]
async fn a_start_looks_once_for_each_lost_range_of_a_path() {
    const RANGES: usize = 1_000;
    for source in [Source::File, Source::SyslogSpool] {
        for (kept, at_most) in [(0, RANGES + 2), (RANGES - 1, 2 * RANGES)] {
            let at = format!("{source:?}, range {kept} is of the file that is there");
            let mut rig = rig(source, &format!("owed-looks-{kept}"), RANGES).await;
            rig.write_lines(APP, "archived", 60, 100).await;
            rig.settle().await;
            rig.write(APP, "failed", RANGES).await;
            rig.fail_batches(1, None).await;
            let like = rig.row_of(6_000, BatchState::ReplayRequired).await;
            rig.stop();
            let ranges = (0..RANGES as u64).map(|n| (6_000 + 20 * n, 6_020 + 20 * n));
            rig.split_failed_row(&like, ranges, |nth, marker| {
                if nth == kept {
                    marker
                } else {
                    of_another(marker)
                }
            })
            .await;
            let counted = rig.refused();
            LOOKS.set(0);
            rig.start().await;
            let looks = LOOKS.get();
            println!("looks for a file at a start: {looks} ({at})");
            assert_eq!(rig.refused() - counted, RANGES as u64 - 1, "{at}");
            assert!(looks <= at_most, "{at}: {looks}");
            assert!(looks >= RANGES - 1, "{at}: {looks}: the control");
            // A pass takes in so many batches, and these are 1,000.
            let until = Instant::now() + Duration::from_secs(120);
            rig.settle().await;
            while !rig.lines_lost().await.is_empty() && Instant::now() < until {
                rig.settle().await;
            }
            rig.assert_once(&at).await;
        }
    }
}

/// The file is renamed and cut, so the source refuses to read the range again, and a
/// new file is put at the path, before that or after it. Both show that the range is
/// gone: it is named and counted once.
#[tokio::test]
async fn a_range_that_is_refused_is_named_once_when_a_new_file_comes() {
    for source in [Source::File, Source::WholeFile] {
        for is_there_first in [true, false] {
            let at = format!("{source:?}, the new file is there first: {is_there_first}");
            let mut rig = rig(source, &format!("owed-refused-{is_there_first}"), 1_000).await;
            rig.write_lines(APP, "archived", 50, 100).await;
            rig.settle().await;
            rig.write(APP, "failed", 2).await;
            rig.fail_batches(1, None).await;
            assert!(rig.heard().is_nothing(), "{at}: the control");
            let path = rig.path(APP);
            let file = std::fs::OpenOptions::new().write(true).open(&path);
            rotate(&path);
            file.unwrap().set_len(0).unwrap();
            if !is_there_first {
                let _ = rig.pass(true).await;
            }
            rig.write(APP, "fresh", 8).await;
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, ["failed"], "{at}");
            let heard = rig.heard();
            assert_eq!(heard.refused, 1, "{at}: {heard:?}");
            assert!(heard.told.contains(&Told::GivenUp), "{at}: {heard:?}");
            assert_eq!(rig.given_up(), 1, "{at}");
        }
    }
}

/// The same after two tries, with a longer file at the second: the ledger names the
/// range as the first one found it, and the engine as the last one did. The file grows
/// by a part of a line, which is in no batch.
#[tokio::test]
async fn a_range_that_is_refused_after_its_file_grew_is_named_once() {
    let mut rig = rig(Source::File, "owed-refused-grown", 1_000).await;
    rig.write_lines(APP, "archived", 50, 100).await;
    rig.settle().await;
    rig.write(APP, "failed", 2).await;
    rig.fail_batches(1, None).await;
    let path = rig.path(APP);
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap();
    file.write_all(b"a part of a line").unwrap();
    rig.fail_batches(1, None).await;
    assert!(rig.heard().is_nothing(), "the control");
    rotate(&path);
    file.set_len(0).unwrap();
    let _ = rig.pass(true).await;
    rig.write(APP, "fresh", 8).await;
    rig.settle().await;
    assert_eq!(rig.lines_lost().await, ["failed"]);
    let heard = rig.heard();
    assert_eq!(heard.refused, 1, "{heard:?}");
    assert_eq!(rig.given_up(), 1);
}

/// The file is gone when the batch of the range fails: the range is owed, as the file
/// may come back, and is not among those that were given up. It is once another file
/// is at the path. It was named and counted at first, and is not counted again.
#[tokio::test]
async fn a_range_with_nothing_at_its_path_is_given_up_once_another_file_is_there() {
    for source in FILES {
        let at = format!("{source:?}");
        let mut rig = rig(source, "owed-gone-then-other", 1_000).await;
        rig.hold_no_file();
        rig.write_lines(APP, "archived", 50, 100).await;
        rig.settle().await;
        rig.write(APP, "failed", 2).await;
        let path = rig.path(APP);
        let remove = move || std::fs::remove_file(path).unwrap();
        rig.fail_batches(1, Some(Box::new(remove))).await;
        let source_type = source.source_type();
        assert_eq!(rig.heard().refused, 1, "{at}");
        assert_eq!(rig.given_up(), 0, "{at}: it is owed");
        assert_eq!(rig.engine().ranges_owed(&source_type), 1, "{at}");

        rig.write(APP, "fresh", 8).await;
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, ["failed"], "{at}");
        assert_eq!(rig.heard().refused, 0, "{at}: once");
        assert_eq!(rig.given_up(), 1, "{at}");
        assert_eq!(rig.engine().ranges_owed(&source_type), 0, "{at}");
    }
}

/// The same, but the file comes back for one more try, which fails. The range is given
/// up when the file is replaced after that, and is not counted again.
#[tokio::test]
async fn a_range_that_was_named_and_handed_back_is_not_counted_again() {
    for source in FILES {
        let at = format!("{source:?}");
        let mut rig = rig(source, "owed-named-and-back", 1_000).await;
        rig.hold_no_file();
        rig.write_lines(APP, "archived", 50, 100).await;
        rig.settle().await;
        rig.write(APP, "failed", 2).await;
        let path = rig.path(APP);
        // Not beside it, where it would be found.
        let away = rig.dir.path().join("elsewhere");
        let move_away = || std::fs::rename(&path, &away).unwrap();
        rig.fail_batches(1, Some(Box::new(move_away))).await;
        assert_eq!(rig.heard().refused, 1, "{at}: it is named");

        std::fs::rename(&away, &path).unwrap();
        rig.fail_batches(1, None).await;
        assert_eq!(rig.heard().refused, 0, "{at}: the control");
        assert_eq!(rig.given_up(), 0, "{at}: the control");
        rig.replace(b"", false);
        rig.write(APP, "fresh", 8).await;
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, ["failed"], "{at}");
        assert_eq!(rig.heard().refused, 0, "{at}: once");
        assert_eq!(rig.given_up(), 1, "{at}");
    }
}

/// Failed ranges of one path that were read from two files. The highest is in the file
/// that is there. That says nothing of the other one, whose file is gone.
#[tokio::test]
async fn a_range_is_missed_beside_a_higher_one_of_another_file() {
    for source in FILES {
        let at = format!("{source:?}");
        let mut rig = rig(source, "owed-two-files", 1_000).await;
        rig.write_lines(APP, "archived", 50, 100).await;
        rig.settle().await;
        let higher = RecordedWindow::from_row(&rig.row_of(0, BatchState::SourceCommitted).await);
        let of_another_inode = |mut marker: ProgressMarker| {
            match &mut marker {
                ProgressMarker::File { inode, .. } | ProgressMarker::SyslogSpool { inode, .. } => {
                    *inode = inode.map(|inode| inode + 1);
                }
                ProgressMarker::Kafka { .. } => panic!("no inode: {marker:?}"),
            }
            marker
        };
        let mut lower = higher.clone();
        lower.start = of_another_inode(over(&higher.start, (0, 0)));
        lower.end = of_another_inode(over(&higher.end, (0, 100)));
        for windows in [[&higher, &lower], [&lower, &higher]] {
            let windows = windows.map(Clone::clone).to_vec();
            let source_type = source.source_type();
            let engine = rig.engine();
            let mut adapter = engine.adapters.remove(&source_type).unwrap();
            let lost = Box::pin(not_there(adapter.as_mut(), windows)).await;
            engine.adapters.insert(source_type, adapter);
            let lost: Vec<_> = lost.iter().map(|lost| lost.window.range()).collect();
            assert_eq!(lost, [lower.range()], "{at}");
        }
    }
}

/// A file is changed in place: the last page of the higher of two failed ranges is as it
/// was, and that of the lower one is not. The higher one says nothing of the lower.
/// A spool has no page that would show it.
#[tokio::test]
async fn a_range_is_missed_below_a_higher_one_of_the_same_file() {
    use std::os::unix::fs::FileExt;
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = rig(source, "owed-changed-below", 1_000).await;
        rig.write_lines(APP, "archived", 100, 100).await;
        rig.settle().await;
        let bytes = std::fs::read(rig.path(APP)).unwrap();
        let whole = RecordedWindow::from_row(&rig.row_of(0, BatchState::SourceCommitted).await);
        let window = |from: u64, to: u64| {
            let with_page = |mut marker: ProgressMarker, to: u64| {
                if let ProgressMarker::File {
                    tail_fingerprint, ..
                } = &mut marker
                {
                    *tail_fingerprint = ContentFingerprint::of_tail(&bytes[..to as usize]);
                }
                marker
            };
            let mut window = whole.clone();
            window.start = with_page(over(&whole.start, (from, from)), from);
            window.end = with_page(over(&whole.end, (from, to)), to);
            window
        };
        let (lower, higher) = (window(4_200, 5_000), window(9_200, 10_000));
        for is_changed in [false, true] {
            if is_changed {
                let file = std::fs::OpenOptions::new().write(true).open(rig.path(APP));
                file.unwrap().write_all_at(b"changed", 4_300).unwrap();
            }
            let want = if is_changed {
                vec![lower.range()]
            } else {
                Vec::new()
            };
            for windows in [[&higher, &lower], [&lower, &higher]] {
                let windows = windows.map(Clone::clone).to_vec();
                let source_type = source.source_type();
                let engine = rig.engine();
                let mut adapter = engine.adapters.remove(&source_type).unwrap();
                let lost = Box::pin(not_there(adapter.as_mut(), windows)).await;
                engine.adapters.insert(source_type, adapter);
                let lost: Vec<_> = lost.iter().map(|lost| lost.window.range()).collect();
                assert_eq!(lost, want, "{at}, changed: {is_changed}");
            }
        }
    }
}

/// Two tries at one lost range left a row each, and the file was longer at the second.
/// The start that finds another file at the path names and counts the range once, and
/// the passes after it do not.
#[tokio::test]
async fn a_start_names_a_range_of_a_replaced_file_once_however_often_it_failed() {
    let longer = |mut marker: ProgressMarker| {
        match &mut marker {
            ProgressMarker::File { file_size, .. } => *file_size += 20,
            ProgressMarker::SyslogSpool { file_size, .. } => {
                *file_size = file_size.map(|size| size + 20);
            }
            ProgressMarker::Kafka { .. } => panic!("no size: {marker:?}"),
        }
        marker
    };
    for source in [Source::File, Source::SyslogSpool] {
        let at = format!("{source:?}");
        let mut rig = rig(source, "owed-two-tries", 1_000).await;
        rig.write_lines(APP, "archived", 60, 100).await;
        rig.settle().await;
        rig.write(APP, "failed", 20).await;
        rig.fail_batches(1, None).await;
        let like = rig.row_of(6_000, BatchState::ReplayRequired).await;
        rig.stop();
        let ranges = [(6_000, 6_020), (6_020, 6_040), (6_020, 6_040)];
        rig.split_failed_row(&like, ranges.into_iter(), |nth, marker| match nth {
            0 => marker,
            1 => of_another(marker),
            _ => longer(of_another(marker)),
        })
        .await;
        let counted = rig.refused();
        rig.start().await;
        assert_eq!(rig.refused() - counted, 1, "{at}");
        assert_eq!(rig.given_up(), 0, "{at}: it is in the summary of the start");
        rig.settle().await;
        assert_eq!(rig.refused() - counted, 1, "{at}: once");
        rig.assert_once(&at).await;
    }
}

/// Two files that were at the path one after the other lost the same bytes, and a third
/// one is there at the start. Each range is named and counted.
#[tokio::test]
async fn a_start_names_the_same_range_of_two_replaced_files_twice() {
    for source in [Source::File, Source::SyslogSpool] {
        let at = format!("{source:?}");
        let mut rig = rig(source, "owed-two-files-lost", 1_000).await;
        rig.write_lines(APP, "archived", 60, 100).await;
        rig.settle().await;
        rig.write(APP, "failed", 20).await;
        rig.fail_batches(1, None).await;
        let like = rig.row_of(6_000, BatchState::ReplayRequired).await;
        rig.stop();
        let ranges = [(6_000, 6_020), (6_000, 6_020)];
        rig.split_failed_row(&like, ranges.into_iter(), |nth, marker| {
            let born = format!("202{nth}-01-01T00:00:00+00:00");
            of_another(marker).with_born(Some(born))
        })
        .await;
        let counted = rig.refused();
        rig.start().await;
        assert_eq!(rig.refused() - counted, 2, "{at}");
        rig.settle().await;
        assert_eq!(rig.refused() - counted, 2, "{at}: once each");
        rig.assert_once(&at).await;
    }
}
