//! Failed ranges of files and spools that no hand-back brought back
//! ([`crate::engine::owed`]): archived all the same, once, and the position of
//! their source stays where it is.
//!
//! Kafka has no such range: a hand-back asks the broker nothing.

use super::*;
use crate::engine::owed::{reach, Proof, Settled};
use vtop_adapters::lost_range::Reached;
use vtop_core::types::PrefixDigest;

const FILES: [Source; 3] = [Source::File, Source::WholeFile, Source::SyslogSpool];
const NOT_READ_AGAIN: &str = "could not be read again for";
const GIVEN_UP: &str = "was named and counted before, and is given up now";
const NO_ROW: &str = "failed and is not archived, and the state store has no row of it";

/// A rig on one file whose batches are of `lines` lines.
async fn rig(source: Source, tag: &str, lines: usize) -> Rig {
    Rig::new(source, tag, &[APP], |cfg| cfg.batching.max_records = lines).await
}

fn deleting(cfg: &mut VtopConfig) {
    cfg.batching.max_records = 2;
    if let Some(file) = cfg.sources.file.as_mut() {
        file.delete_after_commit = true;
        file.delete_quiet_seconds = 0;
        file.delete_without_open_check = true;
    }
}

/// How many lines of the log have `phrase`.
fn times(rig: &Rig, phrase: &str) -> usize {
    let lines = rig.logs.lines();
    lines.iter().filter(|line| line.contains(phrase)).count()
}

/// The lines of the log that name a loss.
fn alarms(rig: &Rig) -> Vec<String> {
    let losses = Told::ALL.iter().filter(|told| told.names_a_loss());
    let phrases: Vec<&str> = losses.flat_map(|told| told.phrases()).copied().collect();
    let mut lines = rig.logs.lines();
    lines.retain(|line| phrases.iter().any(|phrase| line.contains(phrase)));
    lines
}

/// A range whose batch could not be recorded, in a file that was renamed.
/// Its hand-back is refused, or accepted when its descriptor was `held`.
async fn without_a_row(source: Source, tag: &str, held: bool) -> Rig {
    let mut rig = rig(source, tag, 100).await;
    if !held {
        rig.hold_no_file();
    }
    rig.write(APP, "failed", 2).await;
    rig.pass_unforced().await;
    FaultyLedger::install(rig.engine(), &[LedgerWrite::Insert]).await;
    rotate(&rig.path(APP));
    let _ = rig.pass(true).await;
    assert_eq!(rig.rows().await.len(), 0, "{source:?}");
    let owed = rig.engine().ranges_owed(&SourceType::File);
    assert_eq!(owed, usize::from(!held), "{source:?}");
    rig.make_room();
    rig
}

/// The rows of the ledger at `url` that are not committed.
async fn open_rows(url: &str) -> Vec<BatchRecord> {
    let wait = Duration::from_secs(30);
    let ledger = connect_state_store_with_deadline(url, wait).await.unwrap();
    let mut rows = ledger.list_batches().await.unwrap();
    rows.retain(|row| row.state != BatchState::SourceCommitted);
    rows
}

/// The ctime and the digest of the two markers of `row`.
fn seen_and_digests(row: &BatchRecord) -> [(Option<String>, Option<PrefixDigest>); 2] {
    [&row.progress_start, &row.progress_end].map(|marker| {
        (
            marker.ctime().map(str::to_owned),
            marker.prefix_digest().cloned(),
        )
    })
}

impl Rig {
    /// Every row that is not committed becomes one of a read that saw the ctime
    /// `seen`, and loses the digest of the bytes unless it `has_digest`. No
    /// engine runs. The rows are those of the ledger that the next one opens,
    /// and are read back: with nothing changed a test can pass all the same.
    async fn change_open_rows(&self, seen: &str, has_digest: bool) {
        let ledger = self.cfg.resolve_state_store().unwrap();
        let url = ledger.expose_secret();
        let before = open_rows(url).await;
        assert!(!before.is_empty(), "no row to change");
        let changed = |marker: &ProgressMarker| {
            let mut marker = marker.clone();
            if !has_digest {
                marker = marker.with_prefix_digest(None);
            }
            let ProgressMarker::File { ctime, .. } = &mut marker else {
                panic!("a file marker: {marker:?}");
            };
            *ctime = Some(seen.to_owned());
            serde_json::to_string(&marker).unwrap().replace('\'', "''")
        };
        let mut sql = String::new();
        for row in &before {
            assert!(row.resume.is_none(), "it would be lost: {row:?}");
            let (start, end) = (changed(&row.progress_start), changed(&row.progress_end));
            sql += &format!(
                "UPDATE batches SET progress_start_json = '{start}', progress_end_json = '{end}' \
                 WHERE batch_id = '{}';",
                row.batch_id.replace('\'', "''")
            );
        }
        // `execute_raw` takes literals; a test process is short.
        let sql: &'static str = Box::leak(sql.into_boxed_str());
        if ledger.is_postgres() {
            #[cfg(feature = "postgres")]
            {
                let on = vtop_state::PgStateStore::connect(url).await.unwrap();
                on.execute_raw(sql).await.unwrap();
            }
        } else {
            let on = vtop_state::SqliteStateStore::connect(url).await.unwrap();
            on.execute_raw(sql).await.unwrap();
        }
        let after = open_rows(url).await;
        let arrived: Vec<_> = after.iter().map(seen_and_digests).collect();
        let wanted: Vec<_> = before
            .iter()
            .map(|row| {
                let digests = seen_and_digests(row).map(|(_, digest)| digest);
                assert!(digests[1].is_some(), "it has one to lose: {row:?}");
                digests.map(|digest| (Some(seen.to_owned()), digest.filter(|_| has_digest)))
            })
            .collect();
        assert_eq!(arrived, wanted);
    }

    /// Start again, with the file open.
    async fn restart(&mut self) {
        if self.engine.is_some() {
            self.stop();
        }
        let_in(&self.path(APP));
        self.start().await;
    }

    async fn assert_once(&self, at: &str) {
        let none = Vec::<String>::new();
        assert_eq!(self.lines_lost().await, none, "{at}: lost");
        let twice = self.groups(|copies| copies > 1).await;
        assert_eq!(twice, none, "{at}: archived twice");
    }

    /// Restart, and find that nothing is read again and that no row is open.
    async fn assert_at_rest(&mut self, at: &str) {
        let at = format!("{at}, {:?}", self.source);
        self.assert_once(&at).await;
        let rows = self.rows().await.len();
        for start in 1..=2 {
            self.restart().await;
            self.settle().await;
            assert_eq!(self.rows().await.len(), rows, "{at}: start {start} read");
        }
        for row in self.rows().await {
            assert!(row.state.is_terminal(), "{at}: {} is open", row.batch_id);
        }
        self.write(APP, "new", 1).await;
        self.settle().await;
        self.assert_once(&format!("{at}, and new lines")).await;
        assert_eq!(self.rows().await.len(), rows + 1, "{at}: only what is new");
    }

    async fn pass(&mut self, force: bool) -> Result<Vec<BatchOutcome>, VtopError> {
        let source_type = self.source.source_type();
        Box::pin(self.engine().run_source(source_type, force)).await
    }

    fn two_lines_a_batch(&mut self) {
        // What is read of a whole file at once is one record.
        match self.source {
            Source::WholeFile => self.cfg.batching.max_bytes = 40,
            _ => self.cfg.batching.max_records = 2,
        }
    }

    /// Start again with batches of two lines, so that a longer range takes
    /// several. A pass that is not forced then archives one of them.
    async fn restart_for_parts(&mut self) {
        self.stop();
        self.two_lines_a_batch();
        self.restart().await;
        self.hold_no_file();
        self.engine().owed.patience = Duration::ZERO;
    }

    /// A pass that is not forced, and `change` while its batch that begins at
    /// `start` waits for its upload.
    async fn pass_and_change(&mut self, start: i128, change: impl FnOnce()) {
        // The gate of an earlier call is open, and the first one counts.
        self.store.gates.lock().unwrap().clear();
        let gate = self.store.gate(&format!("-b{start}-"));
        let source_type = self.source.source_type();
        let ledger = self.engine().store.clone();
        let changing = async {
            let is_it = |row: &BatchRecord| start_position(&row.progress_start) == start;
            while !ledger.list_batches().await.unwrap().iter().any(is_it) {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            change();
            gate.add_permits(1_000_000);
        };
        let engine = self.engine();
        let running = Box::pin(engine.run_source(source_type, false));
        let both = async { tokio::join!(running, changing) };
        let (passed, ()) = tokio::time::timeout(Duration::from_secs(60), both)
            .await
            .expect("the batch was not sealed and settled");
        passed.unwrap();
    }

    /// Passes that are not forced, until no range is owed.
    async fn pass_until_nothing_is_owed(&mut self, at: &str) {
        let source_type = self.source.source_type();
        let until = Instant::now() + Duration::from_secs(60);
        while self.engine().ranges_owed(&source_type) > 0 {
            assert!(Instant::now() < until, "{at}: a range is still owed");
            let _ = self.pass(false).await;
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn committed_ranges(&self) -> Vec<(i128, i128)> {
        let rows = self.rows().await;
        let committed = rows
            .iter()
            .filter(|r| r.state == BatchState::SourceCommitted);
        committed
            .map(|r| {
                (
                    start_position(&r.progress_start),
                    end_position(&r.progress_end),
                )
            })
            .collect()
    }

    async fn row_of(&self, start: i128, state: BatchState) -> BatchRecord {
        let rows = self.rows().await;
        let row = rows
            .iter()
            .find(|r| start_position(&r.progress_start) == start && r.state == state);
        row.unwrap_or_else(|| panic!("no {state} row at {start}: {rows:#?}"))
            .clone()
    }
}

#[tokio::test]
async fn a_range_left_behind_is_archived_and_the_position_stays() {
    if no_mode_stops_us() {
        return;
    }
    for source in FILES {
        let mut rig = rig(source, "owed-once", 2).await;
        rig.leave_behind(APP, "failed", 2, "above", true).await;
        rig.restart().await;
        rig.pass(true).await.unwrap();
        let row = rig.row_of(0, BatchState::SourceCommitted).await;
        assert_eq!(end_position(&row.progress_end), 40);
        assert_eq!(
            row.resume.as_ref().map(end_position),
            Some(60),
            "{source:?}"
        );
        // The object says nothing of it.
        for uri in rig.store.inner.object_uris() {
            let body = rig.store.get_object(&uri).await.unwrap();
            let text = String::from_utf8_lossy(&body);
            assert!(!text.contains("resume"), "{uri}: {text}");
        }
        rig.assert_at_rest("one range").await;
    }
}

/// Each row says in its end when its file was made: of a read at the path, of one
/// of a range left behind, and of one of a file that was renamed. The object does
/// not say it.
#[tokio::test]
async fn every_row_says_when_its_file_was_made() {
    use std::os::unix::fs::MetadataExt;
    if no_mode_stops_us() {
        return;
    }
    for source in FILES {
        let mut rig = rig(source, "owed-born", 2).await;
        rig.leave_behind(APP, "failed", 2, "above", true).await;
        rig.restart().await;
        rig.pass(true).await.unwrap();
        rig.write(APP, "last", 2).await;
        let renamed = format!("{APP}.1");
        rotate(&rig.path(APP));
        // In another tick of the file system's clock.
        std::thread::sleep(Duration::from_millis(20));
        rig.write(APP, "new", 2).await;
        rig.settle().await;

        let made: HashMap<u64, String> = [APP, &renamed]
            .map(|name| {
                let file = std::fs::metadata(rig.path(name)).unwrap();
                let born = file.created().expect("a birth time");
                (file.ino(), chrono::DateTime::<Utc>::from(born).to_rfc3339())
            })
            .into();
        assert_eq!(made.len(), 2, "{source:?}: the control");
        let mut read = BTreeSet::new();
        for row in rig.rows().await {
            let (ProgressMarker::File { inode, .. } | ProgressMarker::SyslogSpool { inode, .. }) =
                &row.progress_end
            else {
                panic!("a file's or a spool's: {row:?}");
            };
            let inode = inode.expect("an inode");
            let born = made.get(&inode).map(String::as_str);
            assert!(born.is_some(), "{source:?}: {row:?}");
            assert_eq!(row.progress_end.born(), born, "{source:?}: {row:?}");
            assert_eq!(row.progress_start.born(), None, "{source:?}: {row:?}");
            read.insert(inode);
        }
        assert_eq!(read.len(), 2, "{source:?}: both were read");
        for uri in rig.store.inner.object_uris() {
            let body = rig.store.get_object(&uri).await.unwrap();
            let text = String::from_utf8_lossy(&body);
            assert!(!text.contains("born"), "{uri}: {text}");
        }
    }
}

/// The newest row of the file is then one that carries a position itself.
#[tokio::test]
async fn ranges_left_behind_are_archived_one_after_the_other_over_restarts() {
    if no_mode_stops_us() {
        return;
    }
    for source in FILES {
        let mut rig = rig(source, "owed-chain", 2).await;
        for (group, above) in [("first", "above"), ("second", "over"), ("third", "top")] {
            if rig.path(APP).exists() {
                let_in(&rig.path(APP));
            }
            rig.engine().owed.put_off();
            rig.leave_behind(APP, group, 2, above, true).await;
        }
        assert_eq!(rig.lines_lost().await, ["first", "second", "third"]);
        for (left, refused) in [
            (2, vec!["-b60-", "-b120-"]),
            // It has two rows by now, and is tried once all the same.
            (1, vec!["-b120-"]),
            (0, vec![]),
        ] {
            rig.restart().await;
            for start in refused {
                rig.store.refuse_once(start);
            }
            let _ = rig.pass(true).await;
            assert_eq!(rig.lines_lost().await.len(), left, "{source:?}");
        }
        rig.assert_at_rest("a chain").await;
    }
}

#[tokio::test]
async fn a_file_that_can_be_read_again_needs_no_restart() {
    if no_mode_stops_us() {
        return;
    }
    for source in FILES {
        let mut rig = rig(source, "owed-running", 2).await;
        rig.leave_behind(APP, "failed", 2, "above", true).await;
        let_in(&rig.path(APP));
        assert_eq!(rig.engine().ranges_owed(&source.source_type()), 1);
        let deadline = Instant::now() + Duration::from_secs(30);
        while !rig.lines_lost().await.is_empty() && Instant::now() < deadline {
            let _ = rig.pass(false).await;
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(rig.engine().ranges_owed(&source.source_type()), 0);
        assert_eq!(rig.refused(), 0, "{source:?}: it was never given up");
        rig.assert_at_rest("while running").await;
    }
}

/// The range is longer than what one batch may hold now, and a batch in the
/// middle of it is refused.
#[tokio::test]
async fn a_range_left_behind_is_archived_in_parts_and_each_part_once() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::SyslogSpool] {
        let mut rig = rig(source, "owed-parts", 10).await;
        rig.leave_behind(APP, "failed", 10, "above", true).await;
        rig.stop();
        rig.cfg.batching.max_records = 2;
        rig.restart().await;
        rig.store.refuse_once("-b80-");
        let _ = rig.pass(true).await;
        assert_eq!(rig.lines_lost().await, ["failed (6 of 10)"], "{source:?}");
        rig.restart().await;
        rig.settle().await;
        rig.assert_at_rest("in parts").await;
    }
}

/// Such a range can take many batches. The pass reads nothing else while it
/// archives them, so when its time is up it stops after one that is committed. A
/// file beside it is read in between, and no part is archived twice, nor when the
/// engine is stopped between two of them. A forced pass goes on to the end, and
/// so does any pass with a range of a spool.
#[tokio::test]
async fn a_range_in_parts_leaves_time_for_the_other_files() {
    if no_mode_stops_us() {
        return;
    }
    for source in FILES {
        for force in [false, true] {
            let at = format!("{source:?}, forced: {force}");
            let at_once = force || source == Source::SyslogSpool;
            let mut rig = Rig::new(source, "owed-parts-time", &["*.log"], |cfg| {
                cfg.batching.max_records = 10;
            })
            .await;
            rig.leave_behind(APP, "failed", 10, "above", true).await;
            rig.restart_for_parts().await;
            let owed = &mut rig.engine().owed;
            (owed.patience, owed.last_patience) = (Duration::ZERO, Duration::ZERO);
            rig.write("beside.log", "beside", 2).await;
            let until = Instant::now() + Duration::from_secs(60);
            let (mut left, mut waits) = (10, true);
            while left > 0 {
                assert!(Instant::now() < until, "{at}: {left} lines are left");
                let _ = rig.pass(force).await;
                let archived = rig.archived().await;
                let failed = rig.written.iter().filter(|(group, _)| *group == "failed");
                let now = failed.filter(|(_, line)| !archived.contains_key(line));
                let now = now.count();
                if at_once {
                    assert_eq!(now, 0, "{at}: one pass for all of it");
                } else {
                    assert!(
                        [left, left - 2].contains(&now),
                        "{at}: {now} of {left} left"
                    );
                }
                left = now;
                if !at_once && left == 6 {
                    // The engine that starts knows the parts from the ledger.
                    rig.restart().await;
                    rig.engine().owed.patience = Duration::ZERO;
                }
                let lost = rig.lines_lost().await;
                waits &= left == 0 || lost.iter().any(|group| group.contains("beside"));
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert_eq!(
                waits, at_once,
                "{at}: the other file waits for all of the range"
            );
            rig.settle().await;
            assert_eq!(rig.refused(), 0, "{at}");
            assert_eq!(times(&rig, NOT_READ_AGAIN), 0, "{at}");
            rig.assert_at_rest(&at).await;
        }
    }
}

/// Between two parts of a range its file is renamed or removed, and there is a new
/// one at its path. The range is read to its end all the same, and the new file
/// once: from its start, also by the starts after that. For a spool, whose range
/// is archived in one pass, that happens within the pass.
///
/// No line names the range as lost. Of a removed file the source says one thing:
/// it kept no descriptor on it, so what was written after the last byte read, if
/// anything was, is not archived.
#[tokio::test]
async fn a_file_that_goes_between_two_parts_is_read_to_the_end() {
    if no_mode_stops_us() {
        return;
    }
    for source in FILES {
        for removed in [false, true] {
            let at = format!("{source:?}, removed: {removed}");
            let mut rig = rig(source, "owed-parts-gone", 10).await;
            // Over the page a fingerprint covers, as above.
            rig.write_lines(APP, "page", 2, 2_100).await;
            rig.settle().await;
            rig.leave_behind(APP, "failed", 10, "above", true).await;
            rig.restart_for_parts().await;
            // No pattern matches it before it is at the path.
            rig.write("next", "new", 2).await;
            let (path, next) = (rig.path(APP), rig.path("next"));
            let end = std::fs::metadata(&path).unwrap().len();
            let change = move || {
                if removed {
                    std::fs::remove_file(&path).unwrap();
                } else {
                    rotate(&path);
                }
                std::fs::rename(&next, &path).unwrap();
            };
            if source == Source::SyslogSpool {
                rig.pass_and_change(4_240, change).await;
                let lost = rig.lines_lost().await;
                assert!(
                    !lost.iter().any(|g| g.starts_with("failed")),
                    "{at}: {lost:?}"
                );
                let owed = rig.engine().ranges_owed(&SourceType::SyslogSpool);
                assert_eq!(owed, 0, "{at}: one pass for all of it");
            } else {
                let _ = rig.pass(false).await;
                assert_eq!(rig.lines_lost().await, ["failed (8 of 10)", "new"], "{at}");
                change();
                rig.pass_until_nothing_is_owed(&at).await;
            }
            rig.settle().await;
            rig.assert_once(&at).await;
            assert_eq!(rig.refused(), 0, "{at}");
            let alarms = alarms(&rig);
            if removed && source != Source::SyslogSpool {
                let rest = format!("anything written to it after byte {end} is not archived");
                assert_eq!(alarms.len(), 1, "{at}: {alarms:#?}");
                assert!(alarms[0].contains(&rest), "{at}: {rest:?} in {alarms:#?}");
            } else {
                assert!(alarms.is_empty(), "{at}: {alarms:#?}");
            }
            let rows = rig.rows().await.len();
            for start in 1..=2 {
                rig.restart().await;
                rig.settle().await;
                rig.assert_once(&format!("{at}, start {start}")).await;
                assert_eq!(rig.rows().await.len(), rows, "{at}: start {start} read");
            }
        }
    }
}

/// So many files are kept open and no more. Without a place for its file a range
/// is read to its end in one pass.
#[tokio::test]
async fn a_range_whose_file_cannot_be_kept_is_archived_in_one_pass() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let mut rig = rig(source, "owed-parts-no-place", 10).await;
        rig.leave_behind(APP, "failed", 10, "above", true).await;
        rig.restart_for_parts().await;
        rig.engine().owed.places = Arc::new(tokio::sync::Semaphore::new(0));
        let _ = rig.pass(false).await;
        assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{source:?}");
        rig.assert_at_rest("no place for its file").await;
    }
}

/// `delete_after_commit` waits for the last part.
#[tokio::test]
async fn a_file_is_not_deleted_between_two_parts() {
    if no_mode_stops_us() {
        return;
    }
    let mut rig = Rig::new(Source::File, "owed-parts-delete", &[APP], |cfg| {
        deleting(cfg);
        cfg.batching.max_records = 10;
    })
    .await;
    // The directory is closed, as in the test of a range in one batch.
    let src = rig.path(APP).parent().unwrap().to_owned();
    rig.hold_no_file();
    let gate = rig.fail_next();
    for _ in 0..10 {
        rig.write(APP, "failed", 1).await;
        rig.pass_unforced().await;
    }
    rig.commit_past(APP, "above", 0, gate, Some(src.clone()))
        .await;
    rig.stop();
    let_in(&src);
    rig.cfg.batching.max_records = 2;
    rig.start().await;
    rig.engine().owed.patience = Duration::ZERO;
    for left in ["failed (8 of 10)", "failed (6 of 10)"] {
        let _ = rig.pass(false).await;
        assert_eq!(rig.lines_lost().await, [left]);
        assert!(rig.path(APP).exists(), "deleted with {left} to archive");
        tokio::time::sleep(Duration::from_millis(1_100)).await;
    }
    rig.pass_until_nothing_is_owed("deleting").await;
    rig.settle().await;
    rig.assert_once("deleting").await;
    assert!(!rig.path(APP).exists(), "archived, and deleted");
}

/// What is missing of a range can be in two places, with archived lines in
/// between: a pass whose time is up stops between them too.
#[tokio::test]
async fn a_pass_stops_between_two_gaps_of_a_range() {
    if no_mode_stops_us() {
        return;
    }
    let mut rig = rig(Source::File, "owed-gaps", 10).await;
    rig.write(APP, "failed", 10).await;
    rig.fail_batches(1, None).await;
    // It is read again in batches of two lines, and two of them fail.
    rig.restart_for_parts().await;
    let gate = rig.store.gate("");
    rig.passes_until("all is read", |rows| rows.len() == 6)
        .await;
    for start in ["-b0-", "-b80-"] {
        rig.store.refuse_once(start);
    }
    let closes = Some(rig.path(APP));
    rig.commit_past(APP, "above", 1, gate, closes).await;
    // The three others are VERIFIED. They are committed once the source is shown
    // to be past them, for which its file has to be opened.
    rig.engine().owed.put_off();
    let_in(&rig.path(APP));
    rig.write(APP, "above", 2).await;
    rig.passes_until("all but the two are committed", |rows| {
        let committed = |r: &&BatchRecord| r.state == BatchState::SourceCommitted;
        rows.iter().filter(committed).count() == 5
    })
    .await;
    assert_eq!(rig.lines_lost().await, ["failed (4 of 10)"]);
    rig.restart_for_parts().await;
    let _ = rig.pass(false).await;
    assert_eq!(rig.lines_lost().await, ["failed (2 of 10)"]);
    rig.settle().await;
    rig.assert_at_rest("two gaps").await;
}

/// Two files with a range in parts, and a second or more between two passes, so
/// that both are due in each: neither waits for all of the other's.
#[tokio::test]
async fn ranges_in_parts_of_two_files_take_turns() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let mut rig = Rig::new(source, "owed-turns", &["*.log"], |cfg| {
            cfg.batching.max_records = 10;
        })
        .await;
        let files = [("a.log", "first", "above"), ("b.log", "second", "over")];
        for (name, group, above) in files {
            rig.engine().owed.put_off();
            rig.leave_behind(name, group, 10, above, true).await;
        }
        rig.stop();
        rig.two_lines_a_batch();
        for (name, ..) in files {
            let_in(&rig.path(name));
        }
        rig.start().await;
        rig.engine().owed.patience = Duration::ZERO;
        for _ in 0..2 {
            let _ = rig.pass(false).await;
            tokio::time::sleep(Duration::from_millis(1_100)).await;
        }
        let left = ["first (8 of 10)", "second (8 of 10)"];
        assert_eq!(rig.lines_lost().await, left, "{source:?}");
        rig.settle().await;
        rig.assert_once("in turns").await;
    }
}

/// How long a range could not be read is counted from its last part on.
#[tokio::test]
async fn a_refusal_soon_after_a_part_is_not_reported() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let mut rig = rig(source, "owed-parts-refused", 10).await;
        rig.leave_behind(APP, "failed", 10, "above", true).await;
        rig.restart_for_parts().await;
        rig.engine().owed.report_after = Duration::from_secs(3);
        let _ = rig.pass(false).await;
        tokio::time::sleep(Duration::from_millis(3_100)).await;
        let _ = rig.pass(false).await;
        assert_eq!(rig.lines_lost().await, ["failed (6 of 10)"], "{source:?}");
        FaultyLedger::install(rig.engine(), &[LedgerWrite::Insert]).await;
        let _ = rig.pass(true).await;
        assert_eq!(rig.lines_lost().await, ["failed (6 of 10)"], "{source:?}");
        assert_eq!(times(&rig, NOT_READ_AGAIN), 0, "{source:?}");
        assert_eq!(rig.refused(), 0, "{source:?}");
    }
}

/// The common case: the range was handed back, read again and committed, and
/// its first row is still there. It is retired, and nothing is read again, also
/// when the history was pruned in between.
#[tokio::test]
async fn a_range_that_was_read_again_and_committed_is_retired() {
    for source in FILES {
        for prune in [false, true] {
            let mut rig = rig(source, "owed-archived", 2).await;
            rig.write(APP, "failed", 2).await;
            rig.fail_batches(1, None).await;
            rig.settle().await;
            rig.write(APP, "above", 2).await;
            rig.settle().await;
            let rows = rig.rows().await.len();
            if prune {
                let store = rig.engine().store.clone();
                let later = (Utc::now() + chrono::Duration::hours(1)).to_rfc3339();
                store.prune_committed_history(&later, 100).await.unwrap();
                assert_eq!(rig.rows().await.len(), rows, "all of it is still needed");
            }
            rig.restart().await;
            rig.settle().await;
            assert_eq!(rig.rows().await.len(), rows, "{source:?}: read again");
            rig.row_of(0, BatchState::Superseded).await;
            rig.assert_at_rest("read again before").await;
        }
    }
}

/// The same, and the file is rotated away or cut before the next start: the rows
/// alone show that the range is archived, and nobody is called.
#[tokio::test]
async fn a_range_that_was_read_again_is_retired_without_its_file() {
    for source in FILES {
        for after in ["removed", "renamed", "cut"] {
            let mut rig = rig(source, "owed-rotated", 2).await;
            rig.write(APP, "failed", 2).await;
            rig.fail_batches(1, None).await;
            rig.settle().await;
            rig.write(APP, "above", 2).await;
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, Vec::<String>::new());
            rig.stop();
            match after {
                "removed" => std::fs::remove_file(rig.path(APP)).unwrap(),
                "renamed" => rotate(&rig.path(APP)),
                _ => std::fs::write(rig.path(APP), "").unwrap(),
            }
            if after != "removed" {
                rig.write(APP, "new", 2).await;
            }
            rig.start().await;
            rig.settle().await;
            let at = format!("{source:?}, {after}");
            assert_eq!(rig.refused(), 0, "{at}");
            assert!(!rig.heard().names_a_loss(), "{at}");
            rig.assert_once(&at).await;
            // A file that is found under its new name is read on from there.
            if after != "renamed" || source == Source::SyslogSpool {
                rig.row_of(0, BatchState::Superseded).await;
            }
        }
    }
}

/// A range that was archived late, below the position, and its file is removed or
/// replaced before the next start.
#[tokio::test]
async fn a_range_that_was_archived_late_is_retired_without_its_file() {
    if no_mode_stops_us() {
        return;
    }
    for source in FILES {
        for replaced in [false, true] {
            let mut rig = rig(source, "owed-late-gone", 2).await;
            // Over the page a fingerprint covers: the rows of a shorter spool
            // that has grown since cannot be compared.
            rig.write_lines(APP, "page", 2, 2_100).await;
            rig.settle().await;
            rig.leave_behind(APP, "failed", 2, "above", true).await;
            rig.restart().await;
            rig.pass(true).await.unwrap();
            rig.row_of(4_200, BatchState::ReplayRequired).await;
            rig.stop();
            std::fs::remove_file(rig.path(APP)).unwrap();
            if replaced {
                rig.write(APP, "new", 2).await;
            }
            rig.start().await;
            rig.settle().await;
            let at = format!("{source:?}, replaced: {replaced}");
            assert_eq!(rig.refused(), 0, "{at}");
            assert!(!rig.heard().names_a_loss(), "{at}");
            rig.assert_once(&at).await;
            for row in rig.rows().await {
                assert!(row.state.is_terminal(), "{at}: {} is open", row.batch_id);
            }
        }
    }
}

/// Stopped before the owed batch had settled: nothing of it is archived twice,
/// and a VERIFIED one moves the position neither down nor up.
#[tokio::test]
async fn a_stop_while_a_range_left_behind_is_archived() {
    if no_mode_stops_us() {
        return;
    }
    for source in FILES {
        // On the wire.
        let mut one = rig(source, "owed-crash-wire", 2).await;
        one.leave_behind(APP, "failed", 2, "above", true).await;
        one.restart().await;
        let gate = one.store.gate_manifest("-b0-");
        let pass = tokio::time::timeout(Duration::from_millis(500), one.pass(true)).await;
        assert!(
            pass.is_err(),
            "{source:?}: the batch waits for its manifest"
        );
        one.stop();
        gate.add_permits(1_000_000);
        one.restart().await;
        one.settle().await;
        one.assert_at_rest("stopped on the wire").await;

        // VERIFIED, and its commit is not recorded.
        let mut one = rig(source, "owed-crash-verified", 2).await;
        one.leave_behind(APP, "failed", 2, "above", true).await;
        one.restart().await;
        let commit = LedgerWrite::To(BatchState::SourceCommitted);
        // The pass tries once more at its end.
        FaultyLedger::install(one.engine(), &[commit, commit]).await;
        let _ = one.pass(true).await;
        one.row_of(0, BatchState::Verified).await;
        let rows = one.rows().await.len();
        one.restart().await;
        one.row_of(0, BatchState::SourceCommitted).await;
        one.settle().await;
        assert_eq!(one.rows().await.len(), rows, "{source:?}: read again");
        one.assert_at_rest("stopped at VERIFIED").await;

        // Committed. The row of the range stays open until the next start.
        let mut one = rig(source, "owed-crash-open", 2).await;
        one.leave_behind(APP, "failed", 2, "above", true).await;
        one.restart().await;
        one.pass(true).await.unwrap();
        one.row_of(0, BatchState::ReplayRequired).await;
        one.assert_at_rest("stopped before the row was closed")
            .await;
    }
}

/// The file was written over while the engine was stopped, and starts with
/// other bytes: nothing of it is archived for the range, which stays named and
/// counted.
#[tokio::test]
async fn a_range_left_behind_whose_content_is_gone_is_named_and_counted() {
    if no_mode_stops_us() {
        return;
    }
    for source in FILES {
        let mut rig = rig(source, "owed-gone", 2).await;
        rig.leave_behind(APP, "failed", 2, "above", true).await;
        rig.stop();
        let_in(&rig.path(APP));
        std::fs::write(rig.path(APP), "").unwrap();
        rig.write(APP, "fresh", 6).await;
        for start in 1..=2 {
            let counted = rig.refused();
            rig.start().await;
            rig.settle().await;
            assert_eq!(rig.refused(), counted + 1, "{source:?}: start {start}");
            assert_eq!(rig.lines_lost().await, ["failed"], "{source:?}");
            assert!(rig.heard().names_a_loss(), "{source:?}: start {start}");
            rig.stop();
        }
    }
}

/// The inode and the bytes 0..40 were archived before the file was cut to
/// nothing and written again: that says nothing of what failed there since.
#[tokio::test]
async fn a_row_from_before_a_truncation_does_not_stand_for_the_range() {
    if no_mode_stops_us() {
        return;
    }
    for source in FILES {
        let mut rig = rig(source, "owed-truncated", 2).await;
        rig.write(APP, "old", 2).await;
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, Vec::<String>::new());
        let file = std::fs::OpenOptions::new().write(true).open(rig.path(APP));
        file.unwrap().set_len(0).unwrap();
        let _ = rig.pass(true).await;
        rig.leave_behind(APP, "failed", 2, "above", true).await;
        rig.restart().await;
        rig.settle().await;
        rig.assert_at_rest("after a truncation").await;
    }
}

/// The same bytes at the same place, written again after a truncation, are other
/// lines: the row that archived the first ones was written before these failed.
#[tokio::test]
async fn the_same_bytes_written_again_are_archived_again() {
    if no_mode_stops_us() {
        return;
    }
    for source in FILES {
        let mut rig = rig(source, "owed-same-bytes", 2).await;
        rig.write(APP, "beat", 2).await;
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, Vec::<String>::new());
        let bytes = std::fs::read(rig.path(APP)).unwrap();
        let file = std::fs::OpenOptions::new().write(true).open(rig.path(APP));
        file.unwrap().set_len(0).unwrap();
        let _ = rig.pass(true).await;
        rig.hold_no_file();
        // In another hour, or the object is there already and nothing is put.
        rig.engine().seal_clock = Arc::new(|| Utc::now() + chrono::Duration::hours(1));
        let gate = rig.fail_next();
        for line in bytes.chunks(20) {
            let mut file = std::fs::OpenOptions::new()
                .append(true)
                .open(rig.path(APP))
                .unwrap();
            file.write_all(line).unwrap();
            rig.pass_unforced().await;
        }
        let closes = Some(rig.path(APP));
        rig.commit_past(APP, "above", 0, gate, closes).await;
        rig.restart().await;
        rig.settle().await;
        let archived = rig.committed_ranges().await;
        let copies = archived.iter().filter(|range| **range == (0, 40)).count();
        assert_eq!(copies, 2, "{source:?}: {archived:?}");
    }
}

/// A file that stays closed is reported and counted once, and its range is
/// archived all the same when it opens.
#[tokio::test]
async fn a_file_that_stays_closed_is_reported_once_and_still_tried() {
    if no_mode_stops_us() {
        return;
    }
    for source in FILES {
        let mut rig = rig(source, "owed-report", 2).await;
        rig.leave_behind(APP, "failed", 2, "above", true).await;
        assert_eq!(rig.refused(), 0, "{source:?}: not before its time");
        rig.engine().owed.report_after = Duration::ZERO;
        for _ in 0..3 {
            let _ = rig.pass(true).await;
        }
        assert_eq!(rig.refused(), 1, "{source:?}: once");
        let said = |line: &&String| line.contains("could not be read again for");
        assert_eq!(rig.logs.lines().iter().filter(said).count(), 1);
        let_in(&rig.path(APP));
        rig.settle().await;
        rig.assert_at_rest("after it was reported").await;
    }
}

/// `delete_after_commit` looks at the position, which is at the end of the
/// file: it waits for the range, across a start too.
#[tokio::test]
async fn a_file_is_not_deleted_before_a_range_left_behind_is_archived() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let mut rig = Rig::new(source, "owed-delete", &[APP], deleting).await;
        // Its directory is closed, not the file: a file whose ctime changed
        // since its last batch is not deleted at all.
        let src = rig.path(APP).parent().unwrap().to_owned();
        rig.hold_no_file();
        let gate = rig.fail_next();
        for _ in 0..2 {
            rig.write(APP, "failed", 1).await;
            rig.pass_unforced().await;
        }
        rig.commit_past(APP, "above", 0, gate, Some(src.clone()))
            .await;
        rig.stop();
        let_in(&src);
        rig.start().await;
        assert!(rig.path(APP).exists(), "{source:?}: at the start");
        rig.store.refuse_once("-b0-");
        let _ = rig.pass(true).await;
        assert!(rig.path(APP).exists(), "{source:?}: the range failed again");
        assert_eq!(rig.lines_lost().await, ["failed"]);
        rig.settle().await;
        rig.assert_once("archived").await;
        assert!(!rig.path(APP).exists(), "{source:?}: archived, and deleted");
    }
}

/// The bytes of the range are no longer what they were, and the first page is:
/// what is left of them is in this file only, so it stays.
#[tokio::test]
async fn a_file_with_a_range_that_was_given_up_is_not_deleted() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let mut rig = Rig::new(source, "owed-keep", &[APP], |cfg| {
            deleting(cfg);
            // A whole file is one record.
            cfg.batching.max_records = if source == Source::WholeFile { 1 } else { 50 };
        })
        .await;
        // 5,000 bytes, over the page a fingerprint covers.
        rig.write_lines(APP, "page", 50, 100).await;
        let page = std::fs::read(rig.path(APP)).unwrap();
        rig.store.refuse_once("");
        let gate = rig.store.gate("");
        let _ = rig.pass(false).await;
        rig.hold_no_file();
        lock_out(&rig.path(APP));
        gate.add_permits(1_000_000);
        rig.passes_until("the batch failed", |rows| {
            rows.iter().any(|r| r.state == BatchState::ReplayRequired)
        })
        .await;
        rig.stop();
        // Cut inside the range, and written on.
        let_in(&rig.path(APP));
        std::fs::write(rig.path(APP), &page[..4_500]).unwrap();
        rig.write(APP, "fresh", 2).await;
        rig.written.retain(|(group, _)| *group == "page");
        for start in 1..=2 {
            rig.start().await;
            for _ in 0..4 {
                let _ = rig.pass(true).await;
            }
            assert!(rig.path(APP).exists(), "{source:?}: start {start}");
            rig.stop();
        }
        let kept =
            |line: &&String| line.contains("were given up, and no batch is known to hold them");
        let said = rig.logs.lines().iter().filter(kept).count();
        assert_eq!(said, 2, "{source:?}: once a start");
    }
}

/// The hand-back is accepted, and then the file does not answer while its range
/// is read again: the row is REPLAY_REQUIRED by then, and the range is owed all
/// the same. The file is a source of its own under its new name, and is not
/// deleted before.
#[tokio::test]
async fn a_range_whose_re_read_fails_is_archived_without_a_restart() {
    for source in [Source::File, Source::WholeFile] {
        for deletes in [false, true] {
            let at = format!("{source:?}, deletes: {deletes}");
            let (pattern, tag) = match deletes {
                true => ("app.log*", "owed-re-read-delete"),
                false => (APP, "owed-re-read"),
            };
            let adjust = |cfg: &mut VtopConfig| {
                if deletes {
                    deleting(cfg);
                }
            };
            let mut rig = Rig::new(source, tag, &[pattern], adjust).await;
            rig.write(APP, "failed", 2).await;
            let path = rig.path(APP);
            rig.fail_batches(1, Some(Box::new(move || rotate(&path))))
                .await;
            let failed = rig.row_of(0, BatchState::ReplayRequired).await;
            let files = rig.files().unwrap();
            files.fail_rereads(usize::MAX, Duration::ZERO);
            // Until the file is archived to its end under its new name, if a
            // pattern matches that: a delete is due from then on.
            let new_name = rig.path("app.log.1").display().to_string();
            for pass in 1.. {
                let _ = rig.pass(true).await;
                assert!(rig.path("app.log.1").exists(), "{at}: deleted too early");
                assert_eq!(rig.engine().ranges_owed(&SourceType::File), 1, "{at}");
                let due = rig.rows().await.iter().any(|row| {
                    row.state == BatchState::SourceCommitted
                        && row.source_name == new_name
                        && end_position(&row.progress_end) == end_position(&failed.progress_end)
                });
                if due || !deletes {
                    break;
                }
                assert!(pass < 20, "{at}: not archived under its new name");
            }
            // A forced pass hands the range back, and then our own descriptor
            // on the file stops the delete. Between two tries there is none, and
            // it is the owed range that does.
            for _ in 0..5 {
                let _ = rig.pass(false).await;
                assert!(rig.path("app.log.1").exists(), "{at}: deleted too early");
                assert_eq!(rig.engine().ranges_owed(&SourceType::File), 1, "{at}");
            }
            let said = |line: &String| line.contains("could not re-read a failed range");
            assert!(rig.logs.lines().iter().any(said), "{at}: it failed");
            rig.files().unwrap().fail_rereads(0, Duration::ZERO);
            rig.settle().await;
            assert_eq!(rig.engine().ranges_owed(&SourceType::File), 0, "{at}");
            assert_eq!(rig.refused(), 0, "{at}");
            let rows = rig.rows().await;
            let again = rows.iter().any(|row| {
                row.state == BatchState::SourceCommitted && row.source_name == failed.source_name
            });
            assert!(again, "{at}: {rows:#?}");
            assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}");
            assert_eq!(
                rig.path("app.log.1").exists(),
                !deletes,
                "{at}: deleted once all of it is archived"
            );
        }
    }
}

/// Two versions of a file that end in the same page: the second one does not
/// stand for the first, whose range stays named and counted.
#[tokio::test]
async fn an_equal_last_page_does_not_stand_for_another_file() {
    for source in [Source::File, Source::WholeFile] {
        let mut rig = rig(source, "owed-same-tail", 100).await;
        rig.write_lines(APP, "failed", 1, 5_000).await;
        rig.write_lines(APP, "tail", 1, 4_200).await;
        let first = std::fs::read(rig.path(APP)).unwrap();
        let line = "y".repeat(4_999);
        let second = [line.as_bytes(), &first[4_999..]].concat();
        assert_eq!(first.len(), second.len());
        rig.written.push(("fresh", line));
        let path = rig.path(APP);
        let rewrite = Box::new(move || {
            // In another tick of the file system's clock.
            std::thread::sleep(Duration::from_millis(20));
            std::fs::write(path, second).unwrap();
        });
        rig.fail_batches(1, Some(rewrite)).await;
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, ["failed"], "{source:?}");
        let failed = rig.row_of(0, BatchState::ReplayRequired).await;
        let fresh = rig.row_of(0, BatchState::SourceCommitted).await;
        assert_eq!(
            end_position(&failed.progress_end),
            end_position(&fresh.progress_end)
        );
        let tail = failed.progress_end.tail_fingerprint();
        assert!(tail.is_some() && tail == fresh.progress_end.tail_fingerprint());
        rig.heard();
        for start in 1..=2 {
            let counted = rig.refused();
            rig.restart().await;
            rig.settle().await;
            assert_eq!(rig.refused(), counted + 1, "{source:?}: start {start}");
            assert!(rig.heard().names_a_loss(), "{source:?}: start {start}");
        }
        rig.row_of(0, BatchState::ReplayRequired).await;
    }
}

/// Two versions that agree in the first and in the last page, and not in
/// between: the committed row of the second one does not close the failed row of
/// the first. That of the same bytes, read again, does.
#[tokio::test]
async fn a_row_of_other_bytes_between_the_same_pages_does_not_stand_for_the_range() {
    for source in [Source::File, Source::WholeFile] {
        for has_others in [false, true] {
            let mut rig = rig(source, "owed-between", 100).await;
            for group in ["head", "failed", "tail"] {
                rig.write_lines(APP, group, 1, 5_000).await;
            }
            let change = has_others.then(|| {
                let path = rig.path(APP);
                let mut second = std::fs::read(&path).unwrap();
                second[5_000..9_999].fill(b'y');
                Box::new(move || {
                    // In another tick of the file system's clock.
                    std::thread::sleep(Duration::from_millis(20));
                    std::fs::write(path, second).unwrap();
                }) as Box<dyn FnOnce()>
            });
            rig.fail_batches(1, change).await;
            rig.settle().await;
            let case = format!("{source:?}, other bytes: {has_others}");
            let failed = rig.row_of(0, BatchState::ReplayRequired).await;
            let then = rig.row_of(0, BatchState::SourceCommitted).await;
            let ends = [&failed.progress_end, &then.progress_end];
            let tails = ends.map(|end| end.tail_fingerprint().expect("a tail"));
            assert_eq!(tails[0], tails[1], "{case}: the control");
            let heads = ends.map(|end| end.content_fingerprint().expect("a page"));
            assert_eq!(heads[0], heads[1], "{case}: the control");
            let settled = rig.engine().settled(&failed).await.unwrap();
            let is_shown = matches!(settled, Settled::Yes(Proof::Shown));
            assert_eq!(is_shown, !has_others, "{case}: {settled:?}");
            assert!(
                is_shown || matches!(settled, Settled::No),
                "{case}: {settled:?}"
            );
        }
    }
}

/// The file of a range that was left behind was made while its clock was ahead
/// and read after that was set back, so that its times say that it is a new one.
/// The range is archived all the same, by the bytes that were read. Where the
/// row does not have their digest, a first page that reaches to the end of the
/// range says as much. Without either the times decide: it is named and counted.
#[tokio::test]
async fn a_range_is_archived_from_a_file_whose_clock_was_set_back() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        for (is_long, has_digest) in [(false, true), (false, false), (true, true), (true, false)] {
            let case = format!("{source:?}, long: {is_long}, digest: {has_digest}");
            let is_known = has_digest || !is_long;
            let mut rig = rig(source, "owed-clock", 2).await;
            if is_long {
                rig.write_lines(APP, "head", 1, 5_000).await;
                rig.settle().await;
            }
            rig.leave_behind(APP, "failed", 2, "above", true).await;
            rig.stop();
            let born = std::fs::metadata(rig.path(APP)).unwrap().created();
            let born = chrono::DateTime::<Utc>::from(born.expect("a birth time"));
            let seen = (born - chrono::Duration::hours(1)).to_rfc3339();
            rig.change_open_rows(&seen, has_digest).await;

            rig.heard();
            let counted = rig.refused();
            rig.restart().await;
            let _ = rig.pass(true).await;
            assert_eq!(rig.refused() - counted, u64::from(!is_known), "{case}");
            assert_eq!(rig.heard().names_a_loss(), !is_known, "{case}");
            if is_known {
                rig.assert_at_rest(&case).await;
            } else {
                assert_eq!(rig.lines_lost().await, ["failed"], "{case}");
            }
        }
    }
}

/// The failed range is archived, and the engine stopped before it had read the
/// rest of the file, which was renamed. A start that cannot open the file does
/// not close the row, which is all that leads the next one to the rest.
#[tokio::test]
async fn a_start_that_cannot_open_the_file_leaves_its_rest_to_the_next() {
    if no_mode_stops_us() {
        return;
    }
    let mut rig = rig(Source::File, "owed-rest", 2).await;
    rig.write(APP, "failed", 2).await;
    rig.fail_batches(1, None).await;
    rig.write(APP, "rest", 2).await;
    rotate(&rig.path(APP));
    let deadline = Instant::now() + Duration::from_secs(60);
    while rig.lines_lost().await.iter().any(|group| group == "failed") {
        assert!(Instant::now() < deadline, "the range is not archived");
        let _ = rig.pass(true).await;
    }
    assert_eq!(rig.lines_lost().await, ["rest"]);
    rig.stop();
    let rotated = rig.path("app.log.1");
    lock_out(&rotated);
    rig.write(APP, "new", 2).await;
    rig.start().await;
    rig.settle().await;
    rig.row_of(0, BatchState::ReplayRequired).await;
    let said = |line: &&String| line.contains("is archived, but its file cannot be opened now");
    assert_eq!(rig.logs.lines().iter().filter(said).count(), 1);
    assert_eq!(rig.refused(), 0);
    rig.stop();
    let_in(&rotated);
    rig.start().await;
    rig.settle().await;
    rig.assert_once("the file can be opened again").await;
}

/// The flush at a stop does not try what is owed: a supervisor waits for it.
#[tokio::test]
async fn a_stop_leaves_what_is_owed_to_the_next_start() {
    if no_mode_stops_us() {
        return;
    }
    for source in FILES {
        let mut rig = rig(source, "owed-stop", 2).await;
        rig.leave_behind(APP, "failed", 2, "above", true).await;
        let_in(&rig.path(APP));
        let rows = rig.rows().await.len();
        rig.engine().shutting_down = true;
        rig.pass(true).await.unwrap();
        assert_eq!(rig.rows().await.len(), rows, "{source:?}: tried");
        assert_eq!(rig.engine().ranges_owed(&source.source_type()), 1);
        rig.restart().await;
        rig.settle().await;
        rig.assert_at_rest("after the stop").await;
    }
}

/// A run that ends goes on for as long as ranges get archived. When none does,
/// it does not try them all: it says how many are left.
#[tokio::test]
async fn a_forced_pass_does_not_go_on_with_a_store_that_takes_nothing() {
    if no_mode_stops_us() {
        return;
    }
    for source in FILES {
        let mut rig = rig(source, "owed-patience", 2).await;
        for (group, above) in [("first", "above"), ("second", "over"), ("third", "top")] {
            if rig.path(APP).exists() {
                let_in(&rig.path(APP));
            }
            rig.engine().owed.put_off();
            rig.leave_behind(APP, group, 2, above, true).await;
        }
        let_in(&rig.path(APP));
        let source_type = source.source_type();
        assert_eq!(rig.engine().ranges_owed(&source_type), 3, "{source:?}");
        rig.engine().owed.last_patience = Duration::ZERO;
        let rows = rig.rows().await.len();
        rig.store.refuse_once("");
        let _ = rig.pass(true).await;
        assert_eq!(
            rig.rows().await.len(),
            rows + 1,
            "{source:?}: one was tried"
        );
        assert_eq!(rig.engine().ranges_owed(&source_type), 3, "{source:?}");
        let said = |line: &&String| line.contains("2 failed ranges were not tried again");
        assert_eq!(rig.logs.lines().iter().filter(said).count(), 1);
        // The time is not up while they are archived.
        rig.engine().owed.last_patience = Duration::from_secs(60);
        rig.settle().await;
        assert_eq!(rig.engine().ranges_owed(&source_type), 0, "{source:?}");
        rig.assert_at_rest("all of them").await;
    }
}

/// The batch could not be recorded, so there is no row to lead a start to the
/// range: the engine does not promise one.
#[tokio::test]
async fn a_range_with_no_row_is_not_promised_to_the_next_start() {
    if no_mode_stops_us() {
        return;
    }
    for source in FILES {
        let mut rig = rig(source, "owed-no-row", 10).await;
        rig.hold_no_file();
        rig.write(APP, "failed", 2).await;
        rig.pass_unforced().await;
        FaultyLedger::install(rig.engine(), &[LedgerWrite::Insert]).await;
        lock_out(&rig.path(APP));
        let _ = rig.pass(true).await;
        assert_eq!(rig.engine().ranges_owed(&source.source_type()), 1);
        assert_eq!(rig.rows().await.len(), 0, "{source:?}");
        let lines = rig.logs.lines();
        let said: Vec<_> = lines
            .iter()
            .filter(|l| l.contains("not given up"))
            .collect();
        assert_eq!(said.len(), 1, "{source:?}: {said:?}");
        assert!(said[0].contains("has no row of it"), "{}", said[0]);
        assert!(!said[0].contains("the next start"), "{}", said[0]);
        let_in(&rig.path(APP));
        rig.settle().await;
        rig.assert_at_rest("archived by the same process").await;
    }
}

/// The hand-back of a range is refused, and its file is found and can be read all
/// the same. The line does not ask for it to be made readable.
#[tokio::test]
async fn a_refused_range_whose_file_is_found_is_not_called_unreadable() {
    for source in FILES {
        let mut rig = rig(source, "owed-found", 100).await;
        rig.write(APP, "failed", 2).await;
        rig.fail_batches(1, None).await;
        let row = rig.row_of(0, BatchState::ReplayRequired).await;
        let window = RecordedWindow::from_row(&row);
        let of = source.source_type();
        let mut adapter = rig.engine().adapters.remove(&of).unwrap();
        for said in [false, true] {
            let owe = rig
                .engine()
                .owe(adapter.as_mut(), &window, Vec::new(), &"refused", said);
            assert!(owe.await, "{source:?}");
        }
        let mut lines = rig.logs.lines();
        lines.retain(|line| line.contains("not given up"));
        assert_eq!(lines.len(), 1, "{source:?}: {lines:?}");
        let has = |text: &str| lines[0].contains(text);
        assert!(
            has("was not handed back at first: refused"),
            "{source:?}: {lines:?}"
        );
        assert!(
            has("one of the next tries archives the range"),
            "{source:?}"
        );
        assert!(!has("Make the file readable"), "{source:?}: {lines:?}");
    }
}

/// The names of files are listed once for many ranges. One that is not found by
/// them is looked for by new ones, before it is called gone.
#[tokio::test]
async fn a_file_renamed_after_its_directory_was_listed_is_found() {
    for source in [Source::File, Source::WholeFile] {
        let mut rig = rig(source, "owed-names", 100).await;
        rig.write(APP, "failed", 2).await;
        rig.fail_batches(1, None).await;
        rig.hold_no_file();
        let row = rig.row_of(0, BatchState::ReplayRequired).await;
        let window = RecordedWindow::from_row(&row);
        let (one, two) = (rig.path("app.log.1"), rig.path("app.log.2"));
        rotate(&rig.path(APP));
        let mut adapter = rig.engine().adapters.remove(&SourceType::File).unwrap();
        let files = adapter.as_any_mut().downcast_mut::<FileSource>().unwrap();
        files.list_names_once(true);
        let found = reach(adapter.as_mut(), &window, false).await;
        assert!(matches!(found, Some(Reached::Same(_))), "{found:?}");
        std::fs::rename(one, two).unwrap();
        let found = reach(adapter.as_mut(), &window, true).await;
        assert!(matches!(found, Some(Reached::Gone)), "{found:?}");
        let found = reach(adapter.as_mut(), &window, false).await;
        assert!(matches!(found, Some(Reached::Same(_))), "{found:?}");
    }
}

/// The hand-back of a range is accepted, and each read of it fails: a bad
/// sector. The file at the path is read all the same, and the range is named
/// and counted once.
#[tokio::test]
async fn a_range_whose_re_read_always_fails_holds_nothing_up() {
    for source in [Source::File, Source::WholeFile] {
        for (pattern, held) in [(APP, false), ("app.log*", false), (APP, true)] {
            let at = format!("{source:?}, {pattern}, descriptor held: {held}");
            let tag = format!("owed-bad-sector-{}-{held}", pattern.len());
            let mut rig = Rig::new(source, &tag, &[pattern], |cfg| {
                cfg.batching.max_records = if source == Source::WholeFile { 1 } else { 2 };
            })
            .await;
            if !held {
                rig.hold_no_file();
            }
            rig.write(APP, "failed", 2).await;
            let path = rig.path(APP);
            rig.fail_batches(1, Some(Box::new(move || rotate(&path))))
                .await;
            rig.make_room();
            let hold_for = Duration::from_secs(if held { 3_600 } else { 0 });
            rig.files().unwrap().fail_rereads(usize::MAX, hold_for);
            rig.write(APP, "new", 2).await;
            let until = Instant::now() + Duration::from_secs(20);
            while rig.lines_lost().await.contains(&"new".to_owned()) {
                assert!(Instant::now() < until, "{at}: the file at the path waits");
                rig.pass_unforced().await;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert_eq!(rig.refused(), 0, "{at}: too early");
            // Under a name that is a source, the renamed file is read as well,
            // and these reads do not fail here.
            let covered = pattern != APP;
            let lost: &[&str] = if covered { &[] } else { &["failed"] };
            assert_eq!(rig.lines_lost().await, lost, "{at}");
            // As if five minutes were over.
            rig.engine().owed.report_after = Duration::ZERO;
            let until = Instant::now() + Duration::from_secs(20);
            while rig.refused() == 0 {
                assert!(Instant::now() < until, "{at}: not counted");
                rig.pass_unforced().await;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let on = Instant::now() + Duration::from_secs(5);
            while Instant::now() < on {
                rig.pass_unforced().await;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert_eq!(times(&rig, NOT_READ_AGAIN), 1, "{at}");
            assert_eq!(rig.refused(), 1, "{at}: counted once");
            rig.files().unwrap().fail_rereads(0, hold_for);
            rig.settle().await;
            assert_eq!(rig.refused(), 1, "{at}: and archived");
            assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}");
            if !covered {
                rig.assert_once(&at).await;
            }
        }
    }
}

/// `process-once` ends after a pass in which every file had its turn. The file
/// at the path has one after the re-read under the same path failed.
#[tokio::test]
async fn a_failing_re_read_leaves_process_once_a_pass_for_the_file_at_the_path() {
    for source in [Source::File, Source::WholeFile] {
        let mut rig = rig(source, "owed-bad-sector-once", 100).await;
        rig.hold_no_file();
        rig.write(APP, "failed", 2).await;
        let path = rig.path(APP);
        rig.fail_batches(1, Some(Box::new(move || rotate(&path))))
            .await;
        rig.make_room();
        rig.files()
            .unwrap()
            .fail_rereads(usize::MAX, Duration::ZERO);
        rig.write(APP, "new", 2).await;
        let _ = Box::pin(rig.engine().process_once(SourceType::File)).await;
        assert_eq!(rig.lines_lost().await, ["failed"], "{source:?}");
    }
}

/// Nothing but the engine that runs knows of it: its re-read fails, and it is
/// tried again.
#[tokio::test]
async fn a_range_with_no_row_whose_re_read_fails_is_tried_again() {
    for source in [Source::File, Source::WholeFile] {
        for held in [false, true] {
            let at = format!("{source:?}, descriptor held: {held}");
            let tag = format!("owed-no-row-re-read-{held}");
            let mut rig = without_a_row(source, &tag, held).await;
            rig.files().unwrap().fail_rereads(1, Duration::ZERO);
            let _ = rig.pass(true).await;
            assert_eq!(times(&rig, "could not re-read a failed range"), 1, "{at}");
            assert_eq!(rig.refused(), 0, "{at}");
            assert_eq!(rig.engine().ranges_owed(&SourceType::File), 1, "{at}");
            rig.settle().await;
            rig.assert_once(&at).await;
        }
    }
}

/// What no start finds is named and counted when the engine stops, and what the
/// next start reads on from is not.
#[tokio::test]
async fn a_stop_names_what_it_leaves_without_a_row() {
    for source in [Source::File, Source::WholeFile] {
        let mut rig = without_a_row(source, "owed-no-row-stop", false).await;
        rig.files()
            .unwrap()
            .fail_rereads(usize::MAX, Duration::ZERO);
        let _ = rig.pass(true).await;
        assert_eq!(rig.engine().ranges_owed(&SourceType::File), 1, "{source:?}");
        let (stop, stopped) = tokio::sync::mpsc::unbounded_channel();
        stop.send("test-stop").unwrap();
        let _ = Box::pin(rig.engine().run_until(ChannelShutdown(stopped))).await;
        assert_eq!(times(&rig, NO_ROW), 1, "{source:?}");
        assert_eq!(rig.refused(), 1, "{source:?}");
    }
    for source in FILES {
        let mut rig = rig(source, "owed-no-row-read-on", 100).await;
        rig.write(APP, "failed", 2).await;
        rig.pass_unforced().await;
        FaultyLedger::install(rig.engine(), &[LedgerWrite::Insert]).await;
        let _ = rig.pass(true).await;
        rig.engine().report_owed_without_a_row().await;
        assert_eq!(times(&rig, NO_ROW), 0, "{source:?}");
        assert_eq!(rig.refused(), 0, "{source:?}");
        rig.restart().await;
        rig.settle().await;
        rig.assert_once(&format!("{source:?}: the next start"))
            .await;
    }
}

/// A copy of an archived file is read from its start by the engine that runs,
/// and fails. The next start recognises the copy: its bytes are archived under
/// the first path, and its row is closed.
#[tokio::test]
async fn a_file_recognised_above_its_own_failed_row_is_archived() {
    for source in [Source::File, Source::WholeFile] {
        let mut rig = Rig::new(source, "owed-recognised", &["app.log*"], |cfg| {
            cfg.batching.max_records = 100;
        })
        .await;
        rig.write(APP, "archived", 2).await;
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, Vec::<String>::new());
        std::fs::copy(rig.path(APP), rig.path("app.log.1")).unwrap();
        let file = std::fs::File::options().write(true).open(rig.path(APP));
        file.unwrap().set_len(0).unwrap();
        rig.fail_batches(1, None).await;
        let failed = rig.row_of(0, BatchState::ReplayRequired).await;
        assert!(failed.source_name.ends_with("app.log.1"), "{failed:?}");
        rig.heard();
        for start in 1..=2 {
            rig.restart().await;
            rig.settle().await;
            let at = format!("{source:?}: start {start}");
            assert_eq!(times(&rig, "not in the archive"), 0, "{at}");
            assert_eq!(rig.refused(), 0, "{at}");
            assert_eq!(rig.engine().ranges_owed(&SourceType::File), 0, "{at}");
            let row = rig.row_of(0, BatchState::Superseded).await;
            assert_eq!(row.batch_id, failed.batch_id, "{at}");
            assert_eq!(rig.rows().await.len(), 2, "{at}");
            rig.assert_once(&at).await;
        }
    }
}

/// Of each file that was renamed, one re-read fails, and each takes a turn from
/// the file at the path.
#[tokio::test]
async fn two_failing_re_reads_leave_process_once_a_pass_for_the_file_at_the_path() {
    for source in [Source::File, Source::WholeFile] {
        let mut rig = rig(source, "owed-bad-sectors-once", 100).await;
        rig.hold_no_file();
        for group in ["first", "second"] {
            if rig.path("app.log.1").exists() {
                std::fs::rename(rig.path("app.log.1"), rig.path("app.log.2")).unwrap();
            }
            rig.write(APP, group, 2).await;
            let path = rig.path(APP);
            rig.fail_batches(1, Some(Box::new(move || rotate(&path))))
                .await;
        }
        assert_eq!(rig.engine().ranges_owed(&SourceType::File), 2, "{source:?}");
        rig.make_room();
        rig.files()
            .unwrap()
            .fail_rereads(usize::MAX, Duration::ZERO);
        rig.write(APP, "new", 2).await;
        let _ = Box::pin(rig.engine().process_once(SourceType::File)).await;
        assert_eq!(rig.lines_lost().await, ["first", "second"], "{source:?}");
    }
}

/// Each attempt to archive a range has a row of its own. The range is owed,
/// named and counted once, and one start closes all of its rows.
#[tokio::test]
async fn a_range_that_failed_three_times_is_owed_and_counted_once() {
    if no_mode_stops_us() {
        return;
    }
    for source in FILES {
        let source_type = source.source_type();
        let mut rig = rig(source, "owed-attempts", 100).await;
        rig.hold_no_file();
        rig.write(APP, "failed", 2).await;
        rig.fail_batches(1, None).await;
        rig.fail_batches(1, None).await;
        let path = rig.path(APP);
        rig.fail_batches(1, Some(Box::new(move || lock_out(&path))))
            .await;
        rig.stop();
        rig.start().await;
        assert_eq!(rig.failed_rows().await, 3, "{source:?}");
        assert_eq!(rig.engine().ranges_owed(&source_type), 1, "{source:?}");
        rig.engine().owed.report_after = Duration::ZERO;
        for _ in 0..3 {
            let _ = rig.pass(true).await;
        }
        assert_eq!(times(&rig, NOT_READ_AGAIN), 1, "{source:?}");
        assert_eq!(rig.refused(), 1, "{source:?}");
        let_in(&rig.path(APP));
        rig.settle().await;
        rig.assert_at_rest("three attempts").await;
    }
    for source in [Source::File, Source::WholeFile] {
        let mut rig = rig(source, "owed-attempts-re-read", 100).await;
        rig.write(APP, "failed", 2).await;
        rig.fail_batches(1, None).await;
        rig.fail_batches(1, None).await;
        let path = rig.path(APP);
        rig.fail_batches(1, Some(Box::new(move || rotate(&path))))
            .await;
        rig.files().unwrap().fail_rereads(1, Duration::ZERO);
        let _ = rig.pass(true).await;
        assert_eq!(rig.engine().ranges_owed(&SourceType::File), 1, "{source:?}");
        rig.settle().await;
        rig.assert_once(&format!("{source:?}")).await;
    }
}

/// A range has a row when only a later write of its batch failed, and when it
/// was read again and failed again. The next start finds it by that.
#[tokio::test]
async fn a_stop_does_not_deny_a_row_that_is_there() {
    for source in [Source::File, Source::WholeFile] {
        for inserted in [true, false] {
            let at = format!("{source:?}, inserted at once: {inserted}");
            let tag = format!("owed-row-is-there-{inserted}");
            let mut rig = if inserted {
                let mut rig = rig(source, &tag, 100).await;
                rig.write(APP, "failed", 2).await;
                rig.pass_unforced().await;
                let write = LedgerWrite::To(BatchState::Sealed);
                FaultyLedger::install(rig.engine(), &[write]).await;
                rotate(&rig.path(APP));
                rig
            } else {
                let rig = without_a_row(source, &tag, true).await;
                rig.store.refuse_once("");
                rig
            };
            let _ = rig.pass(true).await;
            assert_eq!(rig.rows().await.len(), 1, "{at}");
            assert!(!rig.rows().await[0].state.is_terminal(), "{at}");
            rig.engine().report_owed_without_a_row().await;
            assert_eq!(times(&rig, NO_ROW), 0, "{at}");
            assert_eq!(rig.refused(), 0, "{at}");
        }
    }
}

/// Counted while its file could not be read, and then the file is gone: a line
/// says that the engine stops trying, and it is not counted again.
#[tokio::test]
async fn a_counted_range_whose_file_is_replaced_is_given_up_aloud() {
    if no_mode_stops_us() {
        return;
    }
    for source in FILES {
        let mut rig = rig(source, "owed-given-up-later", 100).await;
        rig.hold_no_file();
        rig.write(APP, "failed", 2).await;
        let path = rig.path(APP);
        rig.fail_batches(1, Some(Box::new(move || lock_out(&path))))
            .await;
        rig.engine().owed.report_after = Duration::ZERO;
        let _ = rig.pass(true).await;
        assert_eq!(rig.refused(), 1, "{source:?}");
        assert_eq!(times(&rig, GIVEN_UP), 0, "{source:?}");
        std::fs::remove_file(rig.path(APP)).unwrap();
        rig.write_lines(APP, "new", 2, 30).await;
        rig.settle().await;
        assert_eq!(times(&rig, GIVEN_UP), 1, "{source:?}");
        assert_eq!(rig.refused(), 1, "{source:?}: counted once");
        let left = rig.engine().ranges_owed(&source.source_type());
        assert_eq!(left, 0, "{source:?}");
    }
    // While the source itself goes on trying to read it.
    for source in [Source::File, Source::WholeFile] {
        let mut rig = rig(source, "owed-given-up-re-read", 100).await;
        rig.write(APP, "failed", 2).await;
        let path = rig.path(APP);
        rig.fail_batches(1, Some(Box::new(move || rotate(&path))))
            .await;
        let hour = Duration::from_secs(3_600);
        rig.files().unwrap().fail_rereads(usize::MAX, hour);
        rig.engine().owed.report_after = Duration::ZERO;
        rig.write(APP, "new", 2).await;
        for _ in 0..4 {
            let _ = rig.pass(true).await;
        }
        assert_eq!(rig.refused(), 1, "{source:?}");
        std::fs::remove_file(rig.path("app.log.1")).unwrap();
        rig.files()
            .unwrap()
            .fail_rereads(usize::MAX, Duration::ZERO);
        for _ in 0..4 {
            let _ = rig.pass(true).await;
        }
        assert_eq!(times(&rig, GIVEN_UP), 1, "{source:?}");
        assert_eq!(rig.refused(), 1, "{source:?}: counted once");
    }
}

/// A copy is resumed below the end of the row that recognised it, because a
/// range of its original was never archived. The batch of the copy that holds
/// the range fails and the copy cannot be opened: only what is below the byte
/// it was resumed at is archived.
#[tokio::test]
async fn a_copy_that_fails_above_the_byte_it_is_resumed_at_is_not_taken_for_archived() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        for replaced in [false, true] {
            let at = format!("{source:?}, replaced: {replaced}");
            let tag = format!("owed-copy-over-a-gap-{replaced}");
            let mut rig = rig(source, &tag, 2).await;
            Box::pin(rig.lose_a_range(replaced, true)).await;
            rig.cfg.batching.max_records = 100;
            rig.start().await;
            rig.hold_no_file();
            let copy = rig.path("app.log.1");
            rig.fail_batches(1, Some(Box::new(|| lock_out(&copy))))
                .await;
            let owed = rig.engine().ranges_owed(&SourceType::File);
            assert_eq!(owed, 1, "{at}");
            let _ = rig.pass(true).await;
            assert_eq!(rig.lines_lost().await, ["failed"], "{at}");
            let_in(&copy);
            rig.settle().await;
            for start in 0..=2 {
                let none = Vec::<String>::new();
                assert_eq!(rig.lines_lost().await, none, "{at}, start {start}");
                let twice = rig.groups(|copies| copies > 1).await;
                assert_eq!(twice, ["above"], "{at}, start {start}");
                rig.restart().await;
                rig.settle().await;
            }
        }
    }
}

/// A failed range was archived later than what is above it, and then the file
/// is copied and truncated. The row of that range has no digest: the copy is
/// read from the range on, and not from its start.
#[tokio::test]
async fn a_copy_of_a_file_with_a_range_archived_late_is_read_from_that_range_on() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        for replaced in [false, true] {
            let at = format!("{source:?}, replaced: {replaced}");
            let mut rig = rig(source, "owed-late-copy", 2).await;
            rig.write(APP, "archived", 2).await;
            rig.settle().await;
            rig.leave_behind(APP, "failed", 2, "above", true).await;
            let_in(&rig.path(APP));
            rig.settle().await;
            rig.assert_once(&at).await;
            std::fs::copy(rig.path(APP), rig.path("app.log.1")).unwrap();
            let file = std::fs::File::options().write(true).open(rig.path(APP));
            file.unwrap().set_len(0).unwrap();
            if replaced {
                rig.write(APP, "new", 2).await;
                rig.settle().await;
            }
            rig.stop();
            let paths = vec![rig.path("app.log*").to_string_lossy().into_owned()];
            rig.cfg.sources.file.as_mut().unwrap().paths = paths;
            rig.start().await;
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}");
            let twice = rig.groups(|copies| copies > 1).await;
            assert_eq!(twice, ["failed", "above"], "{at}");
        }
    }
}

/// A copy of `archived` and `more`, whose only batch failed: its row begins
/// below the byte the copy is resumed at.
async fn a_copy_whose_batch_failed(source: Source, tag: &str) -> Rig {
    let mut rig = Rig::new(source, tag, &["app.log*"], |cfg| {
        cfg.batching.max_records = 100;
    })
    .await;
    rig.write(APP, "archived", 2).await;
    rig.settle().await;
    std::fs::copy(rig.path(APP), rig.path("app.log.1")).unwrap();
    rig.write("app.log.1", "more", 1).await;
    let file = std::fs::File::options().write(true).open(rig.path(APP));
    file.unwrap().set_len(0).unwrap();
    rig.fail_batches(1, None).await;
    assert_eq!(rig.lines_lost().await, ["more"], "{source:?}");
    rig
}

/// The failed row of a copy begins below the byte the copy is resumed at. Only
/// the engine that recognised the copy knows that the first lines are archived
/// under the first name, so it closes the row when the rest is archived.
/// (With `delete_after_commit` no copy is recognised: it is read from its start.)
#[tokio::test]
async fn a_failed_row_that_begins_below_the_byte_its_file_is_resumed_at_is_closed() {
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = a_copy_whose_batch_failed(source, "owed-recognised-within").await;
        rig.stop();
        rig.start().await;
        rig.settle().await;
        rig.assert_once(&at).await;
        let failed = rig.failed_rows().await;
        assert_eq!(failed, 0, "{at}: closed by the engine that read the rest");
        let rows = rig.rows().await.len();
        for start in 1..=2 {
            rig.stop();
            rig.start().await;
            rig.settle().await;
            rig.assert_once(&format!("{at}, start {start}")).await;
            assert_eq!(rig.rows().await.len(), rows, "{at}, start {start}");
        }
        assert_eq!(rig.refused(), 0, "{at}");
    }
}

/// The same, when that engine stops before it closes the row. Before it has
/// read the rest, the next one does it all. Between the commit and the row, the
/// next one knows only the copy's own rows: the first lines are archived a
/// second time, and the start after that closes the row.
#[tokio::test]
async fn a_stop_before_the_row_of_a_recognised_copy_is_closed_loses_nothing() {
    for source in [Source::File, Source::WholeFile] {
        for committed in [false, true] {
            let at = format!("{source:?}, the rest is committed: {committed}");
            let tag = format!("owed-recognised-stop-{committed}");
            let mut rig = a_copy_whose_batch_failed(source, &tag).await;
            rig.stop();
            rig.start().await;
            if committed {
                let write = LedgerWrite::To(BatchState::Superseded);
                FaultyLedger::install(rig.engine(), &[write]).await;
                rig.settle().await;
                rig.assert_once(&at).await;
            }
            assert_eq!(rig.failed_rows().await, 1, "{at}");
            for start in 1..=2 {
                let at = format!("{at}, start {start}");
                rig.stop();
                rig.start().await;
                rig.settle().await;
                assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}");
                let twice = rig.groups(|copies| copies > 1).await;
                let expected: &[&str] = if committed { &["archived"] } else { &[] };
                assert_eq!(twice, expected, "{at}");
                let open = usize::from(committed && start == 1);
                assert_eq!(rig.failed_rows().await, open, "{at}");
            }
            assert_eq!(rig.refused(), 0, "{at}");
        }
    }
}
