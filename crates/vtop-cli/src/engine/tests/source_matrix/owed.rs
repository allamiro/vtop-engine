//! Failed ranges of files and spools that no hand-back brought back
//! ([`crate::engine::owed`]): archived all the same, once, and the position of
//! their source stays where it is.
//!
//! Kafka has no such range: a hand-back asks the broker nothing.

mod replaced;

use super::*;
use crate::coverage::HoleReason;
use crate::engine::late::LateRows;
use crate::engine::owed::{
    has_other_bytes, is_read_again, reach, Archived, OwedRanges, Proof, Settled,
};
use std::sync::atomic::Ordering::Relaxed;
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

pub(super) fn deleting(cfg: &mut VtopConfig) {
    cfg.batching.max_records = 2;
    if let Some(file) = cfg.sources.file.as_mut() {
        file.delete_after_commit = true;
        file.delete_quiet_seconds = 0;
        file.delete_without_open_check = true;
    }
}

/// How many lines of the log have `phrase`.
pub(super) fn times(rig: &Rig, phrase: &str) -> usize {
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

/// The change of the ledger that gives `row` the end marker `end`. Where the file
/// resumes is stored in it too, and stays.
pub(super) fn with_end(row: &BatchRecord, end: &ProgressMarker) -> String {
    let mut stored = serde_json::to_value(end).unwrap();
    if let Some(resume) = &row.resume {
        stored["resume"] = serde_json::to_value(resume).unwrap();
    }
    format!(
        "UPDATE batches SET progress_end_json = '{}' WHERE batch_id = '{}';",
        stored.to_string().replace('\'', "''"),
        row.batch_id.replace('\'', "''")
    )
}

/// The change that takes what is known of its object from `row`.
pub(super) fn without_object(row: &BatchRecord) -> String {
    let id = row.batch_id.replace('\'', "''");
    format!("UPDATE batches SET object_sha256 = NULL WHERE batch_id = '{id}';")
}

impl Rig {
    /// The rows that are not committed record no more of what they read than
    /// those of an old release: two pages, and no object.
    pub(super) async fn only_pages_in_open_rows(&self) {
        let ledger = self.cfg.resolve_state_store().unwrap();
        let mut sql = String::new();
        for row in open_rows(ledger.expose_secret()).await {
            let end = row.progress_end.clone().with_prefix_digest(None);
            let end = serde_json::to_string(&end.with_born(None)).unwrap();
            sql += &format!(
                "UPDATE batches SET progress_end_json = '{}', object_sha256 = NULL \
                 WHERE batch_id = '{}';",
                end.replace('\'', "''"),
                row.batch_id.replace('\'', "''")
            );
        }
        assert!(!sql.is_empty(), "no row to change");
        change_ledger(&self.cfg, sql).await;
    }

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
        change_ledger(&self.cfg, sql).await;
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

    /// Run `sql` on the ledger that the next engine opens.
    async fn on_the_ledger(&self, sql: String) {
        change_ledger(&self.cfg, sql).await;
    }

    /// So many more committed batches at the path, of the file that has the
    /// newest one, and as new as that one. They hold what it holds.
    async fn crowd_the_path(&self, batches: usize) {
        let newest = "(SELECT batch_id FROM batches WHERE state = 'source_committed' \
                       ORDER BY created_at DESC, batch_id DESC LIMIT 1)";
        self.on_the_ledger(format!(
            "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < {batches}) \
             INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state, \
                                  progress_start_json, progress_end_json, object_uri, \
                                  object_sha256, created_at, updated_at) \
             SELECT batch_id || '-crowd-' || i, tenant, source_type, source_name, format, \
                    'batching', progress_start_json, progress_end_json, object_uri, \
                    object_sha256, created_at, updated_at \
               FROM batches, n WHERE batch_id = {newest}; \
             UPDATE batches SET state = 'verified' WHERE batch_id LIKE '%-crowd-%'; \
             UPDATE batches SET state = 'source_committed' WHERE batch_id LIKE '%-crowd-%';"
        ))
        .await;
    }

    /// The rows as v0.12 wrote them: its markers had no digest.
    async fn as_v0_12_wrote_them(&self) {
        let ledger = self.cfg.resolve_state_store().unwrap();
        let without = |column: &str| match ledger.is_postgres() {
            true => format!("{column} = ({column}::jsonb - 'prefix_digest')::text"),
            false => format!("{column} = json_remove({column}, '$.prefix_digest')"),
        };
        let (start, end) = (without("progress_start_json"), without("progress_end_json"));
        self.on_the_ledger(format!("UPDATE batches SET {start}, {end};"))
            .await;
    }

    /// Start again, with the file open.
    async fn restart(&mut self) {
        if self.engine.is_some() {
            self.stop();
        }
        let_in(&self.path(APP));
        self.start().await;
    }

    pub(super) async fn assert_once(&self, at: &str) {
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

    pub(super) async fn pass(&mut self, force: bool) -> Result<Vec<BatchOutcome>, VtopError> {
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

    /// A pass, and `change` while its batch that begins at `start` waits for its
    /// upload.
    async fn pass_and_change(&mut self, force: bool, start: i128, change: impl FnOnce()) {
        // The gate of an earlier call is open, and the first one counts.
        self.store.gates.lock().unwrap().clear();
        let gate = self.store.gate(&format!("-b{start}-"));
        let source_type = self.source.source_type();
        let known: Vec<String> = self.rows().await.into_iter().map(|r| r.batch_id).collect();
        let ledger = self.engine().store.clone();
        let changing = async {
            let is_new = |row: &BatchRecord| {
                start_position(&row.progress_start) == start && !known.contains(&row.batch_id)
            };
            while !ledger.list_batches().await.unwrap().iter().any(is_new) {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            change();
            gate.add_permits(1_000_000);
        };
        let engine = self.engine();
        let running = Box::pin(engine.run_source(source_type, force));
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

    pub(super) async fn row_of(&self, start: i128, state: BatchState) -> BatchRecord {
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

/// Why the batch failed stays in its row (`vtopctl status` shows it) when a
/// start owes the range, whether or not the file can be opened by then.
#[tokio::test]
async fn a_range_left_behind_keeps_why_its_batch_failed() {
    if no_mode_stops_us() {
        return;
    }
    let why = |rows: Vec<BatchRecord>| -> Vec<Option<String>> {
        rows.into_iter()
            .filter(|row| start_position(&row.progress_start) == 0)
            .map(|row| row.error_message)
            .collect()
    };
    for source in FILES {
        let mut rig = rig(source, "owed-why", 2).await;
        rig.leave_behind(APP, "failed", 2, "above", true).await;
        let failed = why(rig.rows().await);
        let [Some(error)] = failed.as_slice() else {
            panic!("{source:?}: one failed row with an error: {failed:?}");
        };
        assert!(!error.starts_with("recovered"), "{source:?}: {error}");
        for opens in [false, true] {
            rig.stop();
            if opens {
                let_in(&rig.path(APP));
            }
            rig.start().await;
            rig.row_of(0, BatchState::ReplayRequired).await;
            assert_eq!(why(rig.rows().await), failed, "{source:?}, opens: {opens}");
        }
    }
}

/// The ledger refuses to record that a range left behind is read again.
/// `process-once` says so at its end, and sends its reader to the log for the
/// range. `run` has the counter behind `VtopRecoveryLedgerWriteFailed`, which goes
/// up by one for each start. A start that can open the file knows that later lines
/// are committed, and decides in another place than one that cannot.
#[tokio::test]
async fn a_range_left_behind_without_a_decision_is_named_at_the_end() {
    if no_mode_stops_us() {
        return;
    }
    for source in FILES {
        let mut rig = rig(source, "owed-undecided", 2).await;
        let tenant = rig.cfg.engine.tenant.clone();
        let held = || {
            let labels = [
                ("tenant", tenant.as_str()),
                ("reason", "ledger_write_failed"),
            ];
            counter_value("vtop_recovery_held_total", &labels)
        };
        rig.leave_behind(APP, "failed", 2, "above", true).await;
        rig.stop();
        let writes = [BatchState::Failed, BatchState::ReplayRequired];
        for (opens, refused) in [false, true]
            .into_iter()
            .flat_map(|opens| writes.map(|refused| (opens, refused)))
        {
            if opens {
                let_in(&rig.path(APP));
            }
            let at = format!("{source:?}, opens: {opens}, {refused} is refused");
            let mut engine = rig.new_engine().await;
            FaultyLedger::install(&mut engine, &[LedgerWrite::To(refused)]).await;
            let named = "could not record the replay decision";
            let leaves = "this process leaves it";
            let (before, left_before) = (times(&rig, named), times(&rig, leaves));
            let counted = held();
            let summary = Box::pin(engine.recover()).await.unwrap();
            assert_eq!(held(), counted + 1, "{at}: not counted once");
            let notes = summary.left_of(&source.source_type()).notes();
            assert_eq!(notes, [ranges_undecided_note(1)], "{at}");
            assert!(notes[0].contains(named), "{at}: {}", notes[0]);
            assert_eq!(times(&rig, named), before + 1, "{at}: not in the log");
            let left = times(&rig, leaves) - left_before;
            assert_eq!(left, usize::from(opens), "{at}: decided in the other place");
        }
        rig.start().await;
        rig.settle().await;
        rig.assert_once(&format!("{source:?}")).await;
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
        // No "born" in the name: it is in the manifests, which are searched for it.
        let mut rig = rig(source, "owed-made", 2).await;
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
            // A spool's position is told by it, so a range is handed back with it.
            let is_spool = matches!(row.progress_end, ProgressMarker::SyslogSpool { .. });
            let at_start = born.filter(|_| is_spool);
            assert_eq!(row.progress_start.born(), at_start, "{source:?}: {row:?}");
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
            let lost = rig.lines_lost().await.len();
            assert_eq!(lost, left, "{source:?}: ranges tried more than once");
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
                rig.pass_and_change(false, 4_240, change).await;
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

/// The same with a pattern that matches the new name, and a restart between two
/// parts: the source goes on in the renamed file where it was, and does not read
/// the rest of the range as well.
#[tokio::test]
async fn a_file_renamed_between_two_parts_is_not_read_under_its_new_name_too() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        for stopped in [false, true] {
            let at = format!("{source:?}, renamed while stopped: {stopped}");
            let mut rig = Rig::new(source, "owed-parts-renamed", &["app.log*"], |cfg| {
                cfg.batching.max_records = 10;
            })
            .await;
            rig.write_lines(APP, "page", 2, 2_100).await;
            rig.settle().await;
            rig.leave_behind(APP, "failed", 10, "above", true).await;
            rig.restart_for_parts().await;
            let _ = rig.pass(false).await;
            assert_eq!(rig.lines_lost().await, ["failed (8 of 10)"], "{at}");
            if stopped {
                rig.stop();
            }
            rotate(&rig.path(APP));
            rig.write(APP, "new", 2).await;
            if !stopped {
                let _ = rig.pass(false).await;
            }
            rig.restart().await;
            rig.engine().owed.patience = Duration::ZERO;
            rig.pass_until_nothing_is_owed(&at).await;
            rig.settle().await;
            rig.assert_once(&at).await;
            assert_eq!(rig.refused(), 0, "{at}");
            let rows = rig.rows().await.len();
            rig.restart().await;
            rig.settle().await;
            assert_eq!(rig.rows().await.len(), rows, "{at}: read again");
        }
    }
}

/// The file that is kept open cannot be read for a while, and at its path is
/// another one, or one that cannot be opened. That is no answer, so the file is
/// kept, and the range is read to its end when the error has passed.
#[tokio::test]
async fn a_kept_file_that_cannot_be_read_is_waited_for() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let mut rig = rig(source, "owed-parts-unread", 10).await;
        rig.leave_behind(APP, "failed", 10, "above", true).await;
        rig.restart_for_parts().await;
        let _ = rig.pass(false).await;
        assert_eq!(rig.lines_lost().await, ["failed (8 of 10)"], "{source:?}");
        let path = rig.path(APP);
        let readable = std::fs::File::open(&path).unwrap();
        // A read of a descriptor that is open for writes fails.
        let unreadable = std::fs::File::options().write(true).open(&path).unwrap();
        rig.engine().owed.kept_file().read_through(unreadable);
        std::fs::remove_file(&path).unwrap();
        rig.write(APP, "new", 2).await;
        let hour = rig.engine().owed.gone_for;
        for (gone_for, is_closed) in [(hour, false), (Duration::ZERO, true)] {
            if is_closed {
                lock_out(&path);
            }
            rig.engine().owed.gone_for = gone_for;
            let _ = rig.pass(true).await;
            let_in(&path);
            assert_eq!(rig.lines_lost().await, ["failed (8 of 10)"], "{source:?}");
            assert_eq!(rig.refused(), 0, "{source:?}, closed: {is_closed}");
        }
        rig.engine().owed.gone_for = hour;
        rig.engine().owed.kept_file().read_through(readable);
        rig.settle().await;
        rig.assert_once("read after all").await;
        assert_eq!(rig.refused(), 0, "{source:?}");
    }
}

/// A part of a range is archived, and its file is kept open for the rest and is
/// replaced. Then the object of another batch of the range turns out bad: the range is
/// still read from the file that is kept, and is not given up.
#[tokio::test]
async fn a_range_whose_file_is_kept_stays_owed_when_a_batch_of_it_is_bad() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = rig(source, "owed-parts-bad-batch", 10).await;
        rig.leave_behind(APP, "failed", 10, "above", true).await;
        rig.restart_for_parts().await;
        let window = RecordedWindow::from_row(&rig.row_of(0, BatchState::ReplayRequired).await);
        let _ = rig.pass(false).await;
        assert_eq!(rig.lines_lost().await, ["failed (8 of 10)"], "{at}");
        std::fs::remove_file(rig.path(APP)).unwrap();
        rig.write(APP, "new", 2).await;

        let source_type = source.source_type();
        let engine = rig.engine();
        let mut adapter = engine.adapters.remove(&source_type).unwrap();
        let bad = "the object of its batch is bad";
        let owe = engine.owe(adapter.as_mut(), &window, Vec::new(), &bad, true);
        assert!(Box::pin(owe).await, "{at}: it is given up");
        engine.adapters.insert(source_type.clone(), adapter);
        assert_eq!(rig.engine().ranges_owed(&source_type), 1, "{at}");
        rig.settle().await;
        rig.assert_once(&at).await;
        assert_eq!(rig.refused(), 0, "{at}");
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
/// that both are due in each: neither waits for all of the other's. Both files are
/// kept open meanwhile, and let go when their ranges are done.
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
        let places = rig.engine().owed.places.clone();
        let free = places.available_permits();
        rig.pass_until_nothing_is_owed("in turns").await;
        assert_eq!(places.available_permits(), free + 2, "{source:?}: let go");
        rig.assert_once("in turns").await;
    }
}

/// A forced pass gives up the ranges it did not get to when nothing was archived
/// for a time, and says so. A part of a range that then fails counts as archived.
#[tokio::test]
async fn a_part_shows_that_a_forced_pass_gets_on() {
    if no_mode_stops_us() {
        return;
    }
    for source in FILES {
        let mut rig = Rig::new(source, "owed-parts-forced", &["*.log"], |cfg| {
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
        let patience = Duration::from_secs(2);
        rig.engine().owed.last_patience = patience;
        rig.store.refuse_once("-b40-");
        // The first part takes all of the time.
        let slow = || std::thread::sleep(patience + Duration::from_millis(100));
        rig.pass_and_change(true, 0, slow).await;
        assert_eq!(rig.lines_lost().await, ["first (8 of 10)"], "{source:?}");
        assert_eq!(times(&rig, "were not tried again"), 0, "{source:?}");
        rig.settle().await;
        rig.assert_once("a slow part").await;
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

/// More batches of the path were archived since the range failed than the ledger
/// reads for the answer, and none that it read holds the range. The range was
/// archived, but that is not known: it is read again where the file is there, and
/// where it is gone the log does not call it lost without saying so.
#[tokio::test]
async fn a_range_among_too_many_batches_is_not_known_to_be_archived() {
    const NOT_KNOWN: &str = "is archived is not known";
    for source in FILES {
        for (part, gone) in [(false, false), (false, true), (true, false), (true, true)] {
            let at = format!("{source:?}, part: {part}, gone: {gone}");
            let mut rig = rig(source, "owed-too-many", 2).await;
            rig.write(APP, "failed", 2).await;
            rig.fail_batches(1, None).await;
            rig.settle().await;
            rig.write(APP, "above", 2).await;
            rig.settle().await;
            rig.assert_once(&at).await;
            rig.stop();
            if gone {
                std::fs::remove_file(rig.path(APP)).unwrap();
            }
            let mut engine = rig.new_engine().await;
            let ledger = FaultyLedger::install(&mut engine, &[]).await;
            ledger
                .only_part
                .store(part, std::sync::atomic::Ordering::Relaxed);
            rig.recover(engine).await;
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}");
            assert_eq!(times(&rig, NOT_KNOWN), usize::from(part), "{at}");
            assert_eq!(rig.refused(), u64::from(part && gone), "{at}");
            assert_eq!(times(&rig, "are not in the archive"), 0, "{at}");
            // Read again it is the same batch, and replaces its own object.
            rig.assert_once(&at).await;
            let mut ranges = rig.committed_ranges().await;
            ranges.retain(|&(start, _)| start == 0);
            let times = 1 + usize::from(part && !gone);
            assert_eq!(ranges.len(), times, "{at}: archived again");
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

/// An owed range is read again, and the ledger does not take its commit in that
/// pass. A later pass writes it, and the file is not kept any longer.
#[tokio::test]
async fn a_file_is_deleted_when_the_commit_of_its_owed_range_is_written_later() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let mut rig = Rig::new(source, "owed-commit-later", &[APP], deleting).await;
        let src = rig.path(APP).parent().unwrap().to_owned();
        rig.hold_no_file();
        rig.write(APP, "failed", 2).await;
        let closed = src.clone();
        rig.fail_batches(1, Some(Box::new(move || lock_out(&closed))))
            .await;
        assert_eq!(rig.engine().ranges_owed(&SourceType::File), 1, "{source:?}");
        let_in(&src);
        let commit = LedgerWrite::To(BatchState::SourceCommitted);
        // The pass tries once more at its end.
        FaultyLedger::install(rig.engine(), &[commit, commit]).await;
        let _ = rig.pass(true).await;
        rig.row_of(0, BatchState::Verified).await;
        assert!(rig.path(APP).exists(), "{source:?}: not committed yet");
        rig.settle().await;
        rig.assert_once("committed later").await;
        let kept = rig.files().unwrap().ranges_kept_for();
        assert_eq!(kept, 0, "{source:?}");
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
            // The rig's own log begins at WARN.
            let (logs, _capturing) = CapturedLogs::start_at(tracing::Level::INFO);
            let times = |phrase: &str| {
                let lines = logs.lines();
                lines.iter().filter(|line| line.contains(phrase)).count()
            };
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
            for _ in 0..5 {
                let _ = rig.pass(false).await;
                assert!(rig.path("app.log.1").exists(), "{at}: deleted too early");
                assert_eq!(rig.engine().ranges_owed(&SourceType::File), 1, "{at}");
            }
            // It is the owed range that keeps the file, also while it is handed
            // back. Where the system can say that a file is open, our own
            // descriptor would stop the delete too, but none was tried.
            assert_eq!(times("not deleting"), 0, "{at}: a delete was tried");
            assert!(
                times("could not re-read a failed range") > 0,
                "{at}: it failed"
            );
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

/// The first range of a file fails twice, and the file is renamed before the second
/// failure. The path has a new file, whose first byte is read next, and the re-read
/// of the old one stops: that range is owed, and is archived without a restart.
#[tokio::test]
async fn the_first_range_of_a_renamed_file_is_owed_when_its_re_read_stops() {
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = rig(source, "owed-first-range", 100).await;
        rig.write(APP, "failed", 2).await;
        rig.fail_batches(1, None).await;
        let path = rig.path(APP);
        rig.fail_batches(1, Some(Box::new(move || rotate(&path))))
            .await;
        rig.write(APP, "new", 2).await;
        rig.files()
            .unwrap()
            .fail_rereads(usize::MAX, Duration::ZERO);
        for _ in 0..4 {
            let _ = rig.pass(true).await;
            assert_eq!(rig.engine().ranges_owed(&SourceType::File), 1, "{at}");
            assert_eq!(rig.refused(), 0, "{at}");
        }
        rig.files().unwrap().fail_rereads(0, Duration::ZERO);
        rig.settle().await;
        assert_eq!(rig.engine().ranges_owed(&SourceType::File), 0, "{at}");
        assert_eq!(rig.refused(), 0, "{at}");
        rig.assert_once(&at).await;
        // Its rows can stay open while the renamed file is there: a start leaves
        // them to a read of what is above the range in it.
        let rows = rig.rows().await.len();
        for start in 1..=2 {
            rig.restart().await;
            rig.settle().await;
            assert_eq!(rig.rows().await.len(), rows, "{at}: start {start} read");
            assert_eq!(rig.refused(), 0, "{at}: start {start}");
        }
    }
}

/// A range was read again and archived, and only the pages in its row say so. Then
/// the re-read of a later range of the file stops for good. The file proves the
/// first one if it is found. If not, the range is named: it is not known to be
/// archived. While the source goes on trying, it is not called missing.
#[tokio::test]
async fn a_range_archived_by_its_pages_is_looked_at_when_a_re_read_stops() {
    const NO_PROOF: &str = "is taken as archived, without proof";
    const AFTER_ALL: &str = "a failed range is archived after all";
    for source in [Source::File, Source::WholeFile] {
        for file in ["found", "removed", "tried"] {
            let at = format!("{source:?}, {file}");
            let mut rig = rig(source, &format!("owed-by-pages-{file}"), 100).await;
            // The rig's own log begins at WARN.
            let (logs, _capturing) = CapturedLogs::start_at(tracing::Level::INFO);
            let said = |phrase: &str| {
                let lines = logs.lines();
                lines.iter().filter(|line| line.contains(phrase)).count()
            };
            // Over a page, so that no page has all of it.
            rig.write_lines(APP, "first", 2, 5_000).await;
            rig.fail_batches(1, None).await;
            rig.settle().await;
            rig.only_pages_in_open_rows().await;
            let first = rig.row_of(0, BatchState::ReplayRequired).await;
            let proof = rig.engine().settled(&first).await.unwrap();
            let by_pages = matches!(proof, Settled::Yes(Proof::Pages(_)));
            assert!(by_pages, "{at}: the control: {proof:?}");
            rig.write(APP, "second", 2).await;
            let path = rig.path(APP);
            rig.fail_batches(1, Some(Box::new(move || rotate(&path))))
                .await;
            let hold_for = Duration::from_secs(if file == "tried" { 3_600 } else { 0 });
            if file == "removed" {
                std::fs::remove_file(rig.path("app.log.1")).unwrap();
            }
            rig.write(APP, "new", 2).await;
            if file != "found" {
                rig.engine().owed.report_after = Duration::ZERO;
            }
            rig.files().unwrap().fail_rereads(usize::MAX, hold_for);
            for _ in 0..4 {
                let _ = rig.pass(true).await;
            }
            // Only the second range is counted, and none that is still tried.
            assert_eq!(rig.refused(), u64::from(file != "found"), "{at}");
            assert_eq!(said(AFTER_ALL) > 0, file == "found", "{at}");
            assert_eq!(said(NO_PROOF), usize::from(file == "removed"), "{at}");
            if file == "found" {
                rig.files().unwrap().fail_rereads(0, hold_for);
                rig.settle().await;
                rig.assert_once(&at).await;
            }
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

/// The range was read again in two parts. The second one ends where the range does,
/// but its row has no digest. The first one has, and by the whole blocks below its
/// end it can be of `others`: then the pages of the two show nothing.
#[tokio::test]
async fn a_part_of_other_bytes_by_its_blocks_does_not_stand_for_the_range() {
    let mut rig = rig(Source::File, "owed-other-blocks", 7).await;
    rig.write_lines(APP, "first", 8, 10_000).await;
    rig.settle().await;
    let parts = [
        rig.row_of(0, BatchState::SourceCommitted).await,
        rig.row_of(70_000, BatchState::SourceCommitted).await,
    ];
    let [part, last] = &parts;
    assert_eq!(end_position(&part.progress_end), 70_000, "the control");
    assert!(part.progress_end.prefix_digest().is_some(), "the control");
    // The batch that failed before them, with all of the range.
    let mut failed = last.clone();
    failed.batch_id = "failed".into();
    failed.created_at = "2000-01-01T00:00:00+00:00".into();
    failed.state = BatchState::ReplayRequired;
    failed.progress_start = part.progress_start.clone();
    assert!(last.progress_end.prefix_digest().is_some(), "the control");
    let without_digest = last.progress_end.clone().with_prefix_digest(None);
    let sql = with_end(part, &part.progress_end.clone().with_born(None))
        + &with_end(last, &without_digest.with_born(None));
    change_ledger(&rig.cfg, sql).await;
    // The engine has read that range, and would know another digest of it.
    rig.engine().owed = OwedRanges::default();
    for others in [false, true] {
        let mut failed = failed.clone();
        failed.object_sha256 = None;
        failed.progress_end = failed.progress_end.with_born(None);
        if others {
            let mut chain = vtop_core::checksum::PrefixChain::new();
            chain.update(&[b'z'; 80_000]);
            let digest = Some(chain.digest());
            failed.progress_end = failed.progress_end.with_prefix_digest(digest);
        }
        let settled = rig.engine().settled(&failed).await.unwrap();
        let by_pages = matches!(settled, Settled::Yes(Proof::Pages(_)));
        assert_eq!(by_pages, !others, "others: {others}: {settled:?}");
        assert!(by_pages || matches!(settled, Settled::No), "{settled:?}");
    }
}

/// What `three_lines` wrote, with other bytes between the same first and last page.
fn with_another_middle(rig: &mut Rig) -> Vec<u8> {
    let mut second = std::fs::read(rig.path(APP)).unwrap();
    second[5_000..9_999].fill(b'y');
    rig.written.push(("fresh", "y".repeat(4_999)));
    second
}

async fn three_lines(rig: &mut Rig) {
    for group in ["head", "failed", "tail"] {
        rig.write_lines(APP, group, 1, 5_000).await;
    }
}

/// Written in place, in another tick of the file system's clock.
fn write_again(path: &Path, content: &[u8]) {
    std::thread::sleep(Duration::from_millis(20));
    std::fs::write(path, content).unwrap();
}

/// The rows in the order they were written in.
async fn rows_in_order(rig: &Rig) -> Vec<BatchRecord> {
    let mut rows = rig.rows().await;
    rows.sort_by(|a, b| (&a.created_at, &a.batch_id).cmp(&(&b.created_at, &b.batch_id)));
    rows
}

/// What is said of a range that another read of its file does not show any more.
const MAY_BE_MISSING: &str = "Bytes of the range may be missing from the archive";

/// A range failed, its file was written again in place with the same first and
/// last page, and the range failed again while the clock was an hour behind. The
/// file cannot be opened, and both are owed by this engine if `in_memory`.
async fn two_contents(source: Source, tag: &str, lines: usize, in_memory: bool) -> Rig {
    let mut rig = rig(source, tag, lines).await;
    rig.hold_no_file();
    three_lines(&mut rig).await;
    let (path, second) = (rig.path(APP), with_another_middle(&mut rig));
    if in_memory {
        rig.fail_batches(1, Some(Box::new(|| lock_out(&path))))
            .await;
        let_in(&path);
        write_again(&path, &second);
    } else {
        let rewrite = Box::new(|| write_again(&path, &second));
        rig.fail_batches(1, Some(rewrite)).await;
    }
    rig.engine().seal_clock = Arc::new(|| Utc::now() - chrono::Duration::hours(1));
    rig.fail_batches(1, Some(Box::new(|| lock_out(&path))))
        .await;
    let at = format!("{source:?}, in memory: {in_memory}");
    let rows = rows_in_order(&rig).await;
    let created = [&rows[0], &rows[1]].map(|row| {
        let created = chrono::DateTime::parse_from_rfc3339(&row.created_at);
        created.expect("a time")
    });
    let apart = created[1] - created[0];
    let clock_was_back = apart < chrono::Duration::milliseconds(1);
    assert!(clock_was_back, "{at}: the control: {created:?}");
    let ends = [&rows[0].progress_end, &rows[1].progress_end];
    let pages = ends.map(|end| (end.content_fingerprint(), end.tail_fingerprint()));
    assert_eq!(pages[0], pages[1], "{at}: the control");
    let digests = ends.map(|end| end.prefix_digest().expect("a digest"));
    assert_ne!(digests[0], digests[1], "{at}: the control");
    if in_memory {
        let owed = rig.engine().ranges_owed(&SourceType::File);
        assert_eq!(owed, 2, "{at}: two contents count as one range");
    }
    rig
}

/// A range fails, its file is written again in place with the same first and
/// last page, and the range fails again. These are two ranges: what the last read
/// found is archived, and that the other may be missing is said and counted. Also
/// when the file was renamed: what is read from it then has no digest. Which of
/// the two is the last is known to the engine that read them, and to the next one
/// by the rows, though the clock was set back in between.
#[tokio::test]
async fn a_range_that_failed_with_two_contents_is_owed_for_each() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        for (in_memory, renamed) in [(false, false), (false, true), (true, false), (true, true)] {
            let at = format!("{source:?}, in memory: {in_memory}, renamed: {renamed}");
            let mut rig = two_contents(source, "owed-two-contents", 100, in_memory).await;
            if !in_memory {
                rig.stop();
                rig.start().await;
                let owed = rig.engine().ranges_owed(&SourceType::File);
                assert_eq!(owed, 2, "{at}: two contents count as one range");
            }
            rig.heard();
            let (counted, said) = (rig.refused(), times(&rig, MAY_BE_MISSING));
            rig.make_room();
            let_in(&rig.path(APP));
            if renamed {
                rotate(&rig.path(APP));
            }
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, ["failed"], "{at}");
            assert_eq!(rig.refused(), counted + 1, "{at}: the loss is not counted");
            assert!(rig.heard().names_a_loss(), "{at}: the loss is not named");
            assert_eq!(
                times(&rig, MAY_BE_MISSING),
                said + 1,
                "{at}: how sure it is"
            );
            let twice = rig.groups(|copies| copies > 1).await;
            assert_eq!(twice, Vec::<String>::new(), "{at}: archived twice");
            assert_eq!(rig.engine().ranges_owed(&SourceType::File), 0, "{at}");
        }
    }
}

/// The same, when a pass gets only to the last of the two and archives it. The
/// other one is named by a later pass, and by the next start again.
#[tokio::test]
async fn a_range_of_another_content_is_named_by_a_later_pass() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        for renamed in [false, true] {
            let at = format!("{source:?}, renamed: {renamed}");
            let lines = if source == Source::WholeFile { 1 } else { 3 };
            let mut rig = two_contents(source, "owed-later-pass", lines, false).await;
            rig.stop();
            rig.start().await;
            let_in(&rig.path(APP));
            if renamed {
                rotate(&rig.path(APP));
            }
            let counted = rig.refused();
            rig.engine().owed.put_off_the_first();
            rig.passes_until("the last content is archived", |rows| {
                rows.iter().any(|r| r.state == BatchState::SourceCommitted)
            })
            .await;
            assert_eq!(rig.refused(), counted, "{at}: the control");
            let owed = rig.engine().ranges_owed(&SourceType::File);
            assert_eq!(owed, 1, "{at}: the control");
            rig.settle().await;
            assert_eq!(
                rig.refused(),
                counted + 1,
                "{at}: not named by a later pass"
            );
            rig.stop();
            let counted = rig.refused();
            rig.start().await;
            rig.settle().await;
            assert_eq!(
                rig.refused(),
                counted + 1,
                "{at}: not named by the next start"
            );
            assert_eq!(rig.lines_lost().await, ["failed"], "{at}");
        }
    }
}

/// [`two_contents`] by the same engine, and a line above them that is archived. The
/// file cannot be opened.
async fn two_contents_left_behind(source: Source, tag: &str) -> Rig {
    let limits = |cfg: &mut VtopConfig| {
        cfg.batching.max_records = 100;
        // A whole file is not cut where the failed range ended, so only its age
        // seals what is read again in a pass that is not forced.
        if source == Source::WholeFile {
            cfg.batching.max_batch_age_seconds = 1;
        }
    };
    let mut rig = Rig::new(source, tag, &[APP], limits).await;
    rig.hold_no_file();
    three_lines(&mut rig).await;
    let (path, second) = (rig.path(APP), with_another_middle(&mut rig));
    rig.fail_batches(1, Some(Box::new(|| lock_out(&path))))
        .await;
    let_in(&path);
    write_again(&path, &second);
    let gate = rig.fail_next();
    // The first content is owed, and a try that is not forced has its time.
    let until = Instant::now() + Duration::from_secs(60);
    while rig.rows().await.len() < 2 {
        assert!(Instant::now() < until, "{source:?}: not read again");
        rig.pass_unforced().await;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    rig.commit_past(APP, "above", 1, gate, Some(path)).await;
    let owed = rig.engine().ranges_owed(&SourceType::File);
    assert_eq!(owed, 2, "{source:?}: two contents count as one range");
    rig
}

/// Two contents of one range are owed, and the one that is tried first is put back,
/// because the ledger refuses or does not answer. The two pages of both are the
/// same, so the file is found for the other one as well. They stay two ranges: what
/// the file holds is archived, and the first content is named and counted once.
///
/// A spool has no digest that tells two contents apart, and Kafka owes no range.
async fn two_contents_stay_two(tag: &str, refused: LedgerWrite, outdated_first: bool) {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let mut rig = two_contents_left_behind(source, tag).await;
        let (counted, said) = (rig.refused(), times(&rig, MAY_BE_MISSING));
        let ledger = FaultyLedger::install(rig.engine(), &[refused]).await;
        let_in(&rig.path(APP));
        rig.engine().owed.try_outdated(outdated_first);
        let _ = rig.pass(true).await;
        let left = ledger.armed.lock().unwrap().len();
        assert_eq!(left, 0, "{source:?}: the control: nothing was refused");
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, ["failed"], "{source:?}: lost");
        assert_eq!(rig.refused(), counted + 1, "{source:?}: not counted once");
        let named = times(&rig, MAY_BE_MISSING);
        assert_eq!(named, said + 1, "{source:?}: not named once");
        let first = &rows_in_order(&rig).await[0];
        assert!(!first.state.is_terminal(), "{source:?}: its row is closed");
        let twice = rig.groups(|copies| copies > 1).await;
        assert_eq!(twice, Vec::<String>::new(), "{source:?}: archived twice");
        assert_eq!(rig.engine().ranges_owed(&SourceType::File), 0, "{source:?}");
    }
}

#[tokio::test]
async fn an_older_content_is_named_when_the_last_one_waits_for_its_commit() {
    let commit = LedgerWrite::To(BatchState::SourceCommitted);
    two_contents_stay_two("owed-older-waits", commit, false).await;
}

#[tokio::test]
async fn an_older_content_is_named_when_the_ledger_does_not_answer_for_the_last_one() {
    two_contents_stay_two("owed-older-no-answer", LedgerWrite::Over, false).await;
}

#[tokio::test]
async fn the_last_content_is_archived_when_the_ledger_does_not_answer_for_an_older_one() {
    two_contents_stay_two("owed-last-no-answer", LedgerWrite::Over, true).await;
}

/// What a start says of a range below what is committed of its file.
const BYTES_MISSING: &str = "are not in the archive, though later ranges of the file are";

/// Unforced passes until the commit of a VERIFIED batch was refused.
async fn pass_until_a_commit_waits(rig: &mut Rig) {
    let until = Instant::now() + Duration::from_secs(60);
    while rig.engine().unsettled.is_empty() {
        assert!(Instant::now() < until, "no commit was refused");
        rig.pass_unforced().await;
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

/// The control: a VERIFIED batch that begins at `start` is of another file than the
/// failed one that begins there, ends at the same byte, and has another digest.
async fn assert_two_files_end_there(rig: &Rig, start: i128, at: &str) {
    let verified = rig.row_of(start, BatchState::Verified).await;
    let rows = rig.rows().await;
    let failed = rows.iter().find(|row| {
        start_position(&row.progress_start) == start
            && matches!(row.state, BatchState::Failed | BatchState::ReplayRequired)
    });
    let ends = [&verified, failed.expect("a failed row")].map(|row| &row.progress_end);
    assert_eq!(end_position(ends[0]), end_position(ends[1]), "{at}");
    assert_ne!(unit_key(ends[0]), unit_key(ends[1]), "{at}: one file");
    assert!(has_other_bytes(ends[0], ends[1]), "{at}: no two digests");
}

/// A range is owed, and its file is rotated away. The new file at the path has a
/// batch that ends at the same byte, as with files or batches of one size, and that
/// batch is VERIFIED and not committed: its commit was refused, or a start holds it
/// back for a range below it that is read again. It says nothing of the old file,
/// which holds the range still.
///
/// A spool has no digest that could be taken for another one of the range, and Kafka
/// owes no range.
async fn a_new_file_that_ends_at_the_same_byte(tag: &str, at_start: bool) {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}, at a start: {at_start}");
        let mut rig = rig(source, tag, 2).await;
        rig.write(APP, "archived", 2).await;
        rig.settle().await;
        rig.leave_behind(APP, "failed", 2, "above", true).await;
        let_in(&rig.path(APP));
        rotate(&rig.path(APP));
        rig.engine().owed.put_off();
        rig.store.gates.lock().unwrap().clear();
        let gate = at_start.then(|| rig.store.gate("-b0-"));
        for (nth, group) in [(3, "lower"), (4, "upper")] {
            if nth == 4 && !at_start {
                rig.passes_until("the lower one is committed", |rows| {
                    let is_committed = |r: &&BatchRecord| r.state == BatchState::SourceCommitted;
                    rows.iter().filter(is_committed).count() == 3
                })
                .await;
                let commit = LedgerWrite::To(BatchState::SourceCommitted);
                FaultyLedger::install(rig.engine(), &[commit]).await;
            }
            for _ in 0..2 {
                rig.write(APP, group, 1).await;
                rig.pass_unforced().await;
            }
        }
        let counted = rig.refused();
        if at_start {
            rig.passes_until("the upper one is verified", |rows| {
                rows.iter().any(|row| row.state == BatchState::Verified)
            })
            .await;
            assert_two_files_end_there(&rig, 40, &at).await;
            // As a kill leaves it: the lower one is still on the wire. The ledger
            // refuses the decision to read it again, so the upper one has to wait.
            let lower =
                rig.rows().await.into_iter().find(|row| {
                    start_position(&row.progress_start) == 0 && !row.state.is_terminal()
                });
            rig.stop();
            drop(gate);
            rig.store.gates.lock().unwrap().clear();
            let mut engine = rig.new_engine().await;
            let ledger = FaultyLedger::install(&mut engine, &[]).await;
            let lower = lower.expect("the lower one").batch_id;
            ledger.claimed.lock().unwrap().push(lower);
            rig.recover(engine).await;
            ledger.claimed.lock().unwrap().clear();
            let is_held = rig.engine().unsettled.iter().any(|row| row.held_back);
            assert!(is_held, "{at}: the control: nothing is held back");
            assert_eq!(times(&rig, BYTES_MISSING), 1, "{at}: not said once");
        } else {
            pass_until_a_commit_waits(&mut rig).await;
            assert_two_files_end_there(&rig, 40, &at).await;
        }
        let owed = rig.engine().ranges_owed(&SourceType::File);
        assert_eq!(owed, 1, "{at}: the control");
        let _ = rig.pass(true).await;
        assert_eq!(rig.refused(), counted, "{at}: the range is given up");
        assert_eq!(times(&rig, MAY_BE_MISSING), 0, "{at}: called rewritten");
        rig.settle().await;
        // What is read again of a whole file is one record, from the lower range to
        // the end of the file, so it holds the upper one too.
        let read_again = match source {
            Source::WholeFile if at_start => vec!["upper"],
            _ => vec![],
        };
        assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}: lost");
        let twice = rig.groups(|copies| copies > 1).await;
        assert_eq!(twice, read_again, "{at}: archived twice");
        assert_eq!(rig.engine().ranges_owed(&SourceType::File), 0, "{at}");
    }
}

#[tokio::test]
async fn a_new_file_that_ends_at_the_same_byte_is_no_rewrite_of_the_old_one() {
    a_new_file_that_ends_at_the_same_byte("owed-new-at-end", false).await;
}

#[tokio::test]
async fn a_new_file_that_ends_at_the_same_byte_is_no_rewrite_at_a_start() {
    a_new_file_that_ends_at_the_same_byte("owed-new-at-start", true).await;
}

/// A start judges its ranges with the VERIFIED rows of every path. One of another
/// path that ends at the same byte cannot give the range up: the first try asks for
/// those of its own path only. But the start did not say that bytes are missing.
#[tokio::test]
async fn a_batch_of_another_path_does_not_keep_a_start_from_naming_a_range() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let two = |cfg: &mut VtopConfig| cfg.batching.max_records = 2;
        let mut rig = Rig::new(source, "owed-other-path", &[APP, "other.log"], two).await;
        rig.leave_behind(APP, "failed", 2, "above", true).await;
        let commit = LedgerWrite::To(BatchState::SourceCommitted);
        FaultyLedger::install(rig.engine(), &[commit]).await;
        for _ in 0..2 {
            rig.write("other.log", "other", 1).await;
            rig.pass_unforced().await;
        }
        pass_until_a_commit_waits(&mut rig).await;
        assert_two_files_end_there(&rig, 0, &at).await;
        let counted = rig.refused();
        rig.restart().await;
        assert_eq!(times(&rig, BYTES_MISSING), 1, "{at}: not said once");
        rig.settle().await;
        rig.assert_once(&at).await;
        assert_eq!(rig.refused(), counted, "{at}: the range is given up");
    }
}

/// The last content is archived below a line that was committed before, by a read
/// that has no digest. Only the row of its failed batch shows then that the range
/// of the first one is another. So that row stays open, and each start names the
/// first range, also when the one before it was stopped before it tried anything.
/// Nothing is archived twice.
#[tokio::test]
async fn the_row_that_shows_that_a_range_was_rewritten_stays_open() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        for tries in [[true, true, true], [false, true, true]] {
            let at = format!("{source:?}, the starts that try: {tries:?}");
            let lines = if source == Source::WholeFile { 1 } else { 3 };
            let mut rig = two_contents(source, "owed-shows-another", lines, false).await;
            rig.engine().owed.put_off();
            let_in(&rig.path(APP));
            rig.write(APP, "above", 3).await;
            rig.passes_until("the lines above are archived", |rows| {
                rows.iter().any(|r| r.state == BatchState::SourceCommitted)
            })
            .await;
            assert_eq!(rig.lines_lost().await.len(), 4, "{at}: the control");
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, ["failed"], "{at}");
            let archived = rig.row_of(0, BatchState::SourceCommitted).await;
            let digest = archived.progress_end.prefix_digest();
            assert_eq!(digest, None, "{at}: the control");
            let rows = rig.rows().await.len();
            let mut counted = rig.refused();
            for (start, tries) in (1..).zip(tries) {
                rig.stop();
                rig.start().await;
                if !tries {
                    assert_eq!(rig.refused(), counted, "{at}: the control");
                    continue;
                }
                rig.settle().await;
                assert_eq!(rig.refused(), counted + 1, "{at}: start {start}: not named");
                counted += 1;
                assert_eq!(rig.lines_lost().await, ["failed"], "{at}: start {start}");
                let twice = rig.groups(|copies| copies > 1).await;
                assert_eq!(twice, Vec::<String>::new(), "{at}: start {start}");
                assert_eq!(
                    rig.rows().await.len(),
                    rows,
                    "{at}: start {start}: read again"
                );
            }
            // Behind the loop: a start that closes one of them names nothing later.
            assert_eq!(rig.failed_rows().await, 2, "{at}: open rows");
        }
    }
}

/// The same for a VERIFIED row that is not committed, because a later read of its
/// range was, in another object. `[20, 40)` and `[40, 15040)` fail, and the file is
/// written again in place with the same pages. `[40, 15040)` is read and verified
/// behind `[20, 40)`, which fails once more, so it is held; it has a digest. The
/// re-read from byte 20 on commits both. If it has no digest, the row that was held
/// stays open then, FAILED. If the source `kept` that of what is below, the new row
/// shows the other content itself, and the held one is closed. The next starts name
/// the range of the first content and read nothing again. Also when the engine was
/// `killed` before it could write that.
/// In whole-file mode the two are read again as one range, up to the end of the
/// file, so none is held above the other.
#[tokio::test]
async fn the_row_of_a_held_batch_that_shows_another_content_stays_open() {
    const RANGE: &str = "b40-15040";
    let starts_at = |row: &BatchRecord| start_position(&row.progress_start);
    for (killed, kept) in [(false, false), (true, false), (false, true), (true, true)] {
        let at = format!("killed: {killed}, digests kept: {kept}");
        let mut rig = rig(Source::File, "owed-held-shows", 1).await;
        rig.write(APP, "archived", 1).await;
        rig.settle().await;
        // Both are on the wire, then both fail. No pass reads them again.
        let gate = rig.fail_next();
        rig.store.refuse_once("");
        rig.write(APP, "below", 1).await;
        rig.passes_until("the first is read", |rows| rows.len() == 2)
            .await;
        rig.write_lines(APP, "failed", 1, 15_000).await;
        rig.passes_until("the second is read", |rows| rows.len() == 3)
            .await;
        gate.add_permits(1_000);
        let deadline = Instant::now() + Duration::from_secs(60);
        let handed_back = |r: &&BatchRecord| r.state == BatchState::ReplayRequired;
        while rig.rows().await.iter().filter(handed_back).count() < 2 {
            assert!(Instant::now() < deadline, "{at}: the two did not fail");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        rig.stop();
        let mut second = std::fs::read(rig.path(APP)).unwrap();
        second[5_000..10_000].fill(b'y');
        let line = String::from_utf8(second[40..15_039].to_vec()).unwrap();
        rig.written.push(("fresh", line));
        write_again(&rig.path(APP), &second);

        rig.store.gates.lock().unwrap().clear();
        let below = rig.store.gate("b20-40");
        rig.store.refuse_once("b20-40");
        rig.store.refuse_head_once(RANGE);
        rig.start().await;
        rig.passes_until("the second is verified", |rows| {
            let verified = rows.iter().filter(|r| r.state == BatchState::Verified);
            verified.map(starts_at).any(|start| start == 40)
        })
        .await;
        let held = rig.row_of(40, BatchState::Verified).await;
        let uri = held.object_uri.as_deref().expect("an object");
        assert!(uri.contains(&held.batch_id), "{at}: the control: {uri}");
        let rows = rows_in_order(&rig).await;
        let first = rows.iter().find(|row| starts_at(row) == 40).unwrap();
        let digests = [first, &held].map(|row| {
            let digest = row.progress_end.prefix_digest();
            digest.expect("a digest").clone()
        });
        assert_ne!(digests[0], digests[1], "{at}: the control");
        if !kept {
            rig.files().unwrap().forget_digests();
        }
        below.add_permits(1_000);
        for _ in 0..500 {
            if rig.engine().unsettled.iter().any(|row| row.held_back) {
                break;
            }
            rig.pass_unforced().await;
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let unsettled = rig.engine().unsettled.iter().map(|row| &row.batch_id);
        assert_eq!(
            unsettled.collect::<Vec<_>>(),
            [&held.batch_id],
            "{at}: held above the failed range"
        );
        let committed = |rows: &[BatchRecord]| {
            let mut rows = rows.iter();
            rows.any(|r| starts_at(r) == 40 && r.state == BatchState::SourceCommitted)
        };
        if killed {
            let write = LedgerWrite::To(BatchState::Failed);
            FaultyLedger::install(rig.engine(), &[write; 8]).await;
            rig.passes_until("the re-read is committed", committed)
                .await;
            rig.row_of(40, BatchState::Verified).await;
        } else {
            rig.settle().await;
            assert!(rig.engine().unsettled.is_empty(), "{at}: the control");
        }
        let copy = rig.row_of(40, BatchState::SourceCommitted).await;
        assert_eq!(copy.object_sha256, held.object_sha256, "{at}: the control");
        assert_ne!(copy.object_uri, held.object_uri, "{at}: the control");
        let digest = copy.progress_end.prefix_digest();
        let wanted = kept.then_some(&digests[1]);
        assert_eq!(digest, wanted, "{at}: the control");
        let stored = |rig: &Rig| rig.store.data_objects().into_iter().collect();
        let (rows, objects): (_, BTreeSet<String>) = (rig.rows().await.len(), stored(&rig));
        for start in 1..=3 {
            let counted = rig.refused();
            rig.stop();
            rig.start().await;
            rig.settle().await;
            let at = format!("{at}, start {start}");
            assert_eq!(rig.refused(), counted + 1, "{at}: not named");
            assert_eq!(rig.lines_lost().await, ["failed"], "{at}");
            let twice = rig.groups(|copies| copies > 1).await;
            assert_eq!(twice, Vec::<String>::new(), "{at}");
            assert_eq!(rig.rows().await.len(), rows, "{at}: read again");
            assert_eq!(stored(&rig), objects, "{at}: uploaded again");
        }
        let rows = rig.rows().await;
        let row = rows.iter().find(|row| row.batch_id == held.batch_id);
        let state = if kept {
            BatchState::Superseded
        } else {
            BatchState::Failed
        };
        assert_eq!(row.map(|row| row.state), Some(state), "{at}: the held one");
        assert_eq!(rig.failed_rows().await, 2 - usize::from(kept), "{at}");
        let retired = times(&rig, "is retired as SUPERSEDED");
        assert_eq!(retired, usize::from(kept), "{at}");
        if kept {
            continue;
        }
        // A start counts no older copy for the held row, and one with a digest
        // shows the rewrite itself: that row is closed as before.
        let mut older = copy.clone();
        older.created_at = "2000-01-01T00:00:00+00:00".into();
        let mut proven = copy.clone();
        let end = copy.progress_end.clone();
        proven.progress_end = end.with_prefix_digest(Some(digests[1].clone()));
        for (what, copy, is_shown) in [
            ("the copy", &copy, true),
            ("an older copy", &older, false),
            ("a copy with a digest", &proven, false),
        ] {
            let shown = rig.engine().shown_only_by(&held, copy).await.unwrap();
            let wanted = is_shown.then(|| first.batch_id.clone());
            assert_eq!(shown.map(|row| row.batch_id), wanted, "{at}: {what}");
        }
    }
}

/// The same for the row of a recognised copy, which the engine closes itself while
/// it runs.
#[tokio::test]
async fn the_row_of_a_copy_that_shows_another_content_stays_open() {
    for source in [Source::File, Source::WholeFile] {
        for has_other in [false, true] {
            let at = format!("{source:?}, another content: {has_other}");
            let mut rig = a_copy_whose_batch_failed(source, "owed-copy-shows", 100).await;
            rig.stop();
            rig.start().await;
            let rows = rows_in_order(&rig).await;
            let failed = rows.iter().find(|row| row.source_name.ends_with(".1"));
            let end = failed.expect("the row of the copy").progress_end.clone();
            assert!(end.prefix_digest().is_some(), "{at}: the control");
            if has_other {
                let mut chain = vtop_core::checksum::PrefixChain::new();
                chain.update(b"another content");
                let other = end.with_prefix_digest(Some(chain.digest()));
                rig.engine().owed.was_read(&other, 0);
            }
            rig.settle().await;
            rig.assert_once(&at).await;
            assert_eq!(rig.engine().owed.to_close(), 0, "{at}");
            assert_eq!(rig.failed_rows().await, usize::from(has_other), "{at}");
        }
    }
}

/// A range has no row, and its file was read again up to the same byte and held
/// other bytes. That failed too, and has a row, which is not one of the first
/// range: a stop names that one.
#[tokio::test]
async fn a_stop_names_a_range_without_a_row_whose_file_was_written_again() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        for has_others in [false, true] {
            let at = format!("{source:?}, other bytes: {has_others}");
            let mut rig = two_contents(source, "owed-no-row-rewritten", 100, false).await;
            let rows = rows_in_order(&rig).await;
            let mut window = RecordedWindow::from_row(&rows[usize::from(!has_others)]);
            window.batch_id = None;
            // As if the row of the first one could not be written. The engine let
            // go of it when it handed the range back.
            let (first, patch) = (&rows[0].batch_id, BatchPatch::default());
            let ledger = rig.engine().store.clone();
            let (now, until) = ("2100-01-01T00:00:00+00:00", "2150-01-01T00:00:00+00:00");
            let name = rig.engine().config.engine.name.clone();
            let claimed = ledger.claim_incomplete_batches(&name, now, until).await;
            assert_eq!(claimed.unwrap().len(), 2, "{at}: the control");
            let closed = ledger.update_batch_state(first, BatchState::Superseded, &patch);
            closed.await.unwrap();
            rig.engine().owed = OwedRanges::default();
            for (row, number) in rows.iter().zip(1..) {
                rig.engine().owed.was_read(&row.progress_end, number);
            }
            let mut adapter = rig.engine().adapters.remove(&SourceType::File).unwrap();
            let owe = rig
                .engine()
                .owe(adapter.as_mut(), &window, Vec::new(), &"a test", false);
            assert!(Box::pin(owe).await, "{at}: the control");
            rig.engine().adapters.insert(SourceType::File, adapter);
            let counted = rig.refused();
            rig.engine().report_owed_without_a_row().await;
            let named = u64::from(has_others);
            assert_eq!(rig.refused(), counted + named, "{at}: not counted");
        }
    }
}

/// The file was put back to its first content after the second attempt. That
/// attempt decides, so both ranges are named, though the first is in the file
/// and is archived with it. The start that finds it archived closes its row. The
/// audit names only the other one. The store was away for both attempts, so their
/// rows name no object, and only the digest of the bytes tells.
#[tokio::test]
async fn a_range_whose_file_was_put_back_is_named_and_closed_later() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let mut rig = two_contents(source, "owed-put-back", 100, false).await;
        let lines = ["head", "failed", "tail"].map(|group| {
            let of_group = rig.written.iter().find(|(g, _)| *g == group);
            format!("{}\n", of_group.expect("written").1)
        });
        let failed = rig.rows().await;
        let objects = failed.iter().map(|row| row.object_sha256.as_ref());
        let objects = objects.collect::<Vec<_>>();
        assert_eq!(objects, [None, None], "{source:?}: the control");
        rig.stop();
        let_in(&rig.path(APP));
        write_again(&rig.path(APP), lines.concat().as_bytes());
        for (start, closed) in [(1, 0), (2, 1)] {
            let at = format!("{source:?}, start {start}");
            let counted = rig.refused();
            rig.start().await;
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, ["fresh"], "{at}");
            assert_eq!(rig.refused(), counted + 1, "{at}: one of the two is named");
            let rows = rig.rows().await;
            let superseded = rows.iter().filter(|r| r.state == BatchState::Superseded);
            assert_eq!(superseded.count(), closed, "{at}");
            assert_eq!(rows.len(), 3, "{at}: archived twice");
            let hole = (0, 15_000, Some(HoleReason::WrittenAgain));
            assert_eq!(audited(&rig).await, (vec![hole], vec![]), "{at}");
            rig.stop();
        }
    }
}

/// Only a byte below the second range was changed. The digest is of all bytes
/// below its end and cannot tell where they differ, so what is said of the range
/// must not say that it is lost: it is archived.
#[tokio::test]
async fn a_change_below_a_range_says_that_bytes_of_it_may_be_missing() {
    if no_mode_stops_us() {
        return;
    }
    let mut rig = rig(Source::File, "owed-change-below", 1).await;
    rig.hold_no_file();
    // A batch of its own for each line, and both fail once the file is closed. The
    // object of the second one is stored by then, so its row has the digest of it.
    rig.store.refuse_once("-b0-");
    rig.store.fail_reads("-b10000-", 1);
    let gate = rig.store.gate("");
    for group in ["first", "second"] {
        rig.write_lines(APP, group, 1, 10_000).await;
        rig.pass_unforced().await;
    }
    let path = rig.path(APP);
    lock_out(&path);
    gate.add_permits(1_000_000);
    rig.pass_until_none_is_under_way().await;
    assert_eq!(rig.failed_rows().await, 2, "the control");
    let owed = rig.engine().ranges_owed(&SourceType::File);
    assert_eq!(owed, 2, "the control: each range for itself");
    let_in(&path);
    let mut content = std::fs::read(&path).unwrap();
    // Behind the first page, and above the last one of the first range.
    content[4_500] = b'y';
    let line = String::from_utf8(content[..9_999].to_vec()).unwrap();
    rig.written.push(("changed", line));
    write_again(&path, &content);
    let counted = rig.refused();
    rig.settle().await;
    assert_eq!(rig.lines_lost().await, ["first"]);
    assert_eq!(rig.refused(), counted + 2);
    assert_eq!(times(&rig, MAY_BE_MISSING), 2);
    assert_eq!(times(&rig, "is not archived"), 0, "said as a fact");
    // Not from the file any more, but by its object, which the later row has too:
    // the next start closes the row of the second range, and the audit agrees.
    let counted = rig.refused();
    rig.restart().await;
    rig.settle().await;
    assert_eq!(rig.refused(), counted + 1, "only the first is named");
    let closed = rig.row_of(10_000, BatchState::Superseded).await;
    let again = rig.row_of(10_000, BatchState::SourceCommitted).await;
    assert_eq!(closed.object_sha256, again.object_sha256, "the control");
    let digests = [&closed, &again].map(|row| row.progress_end.prefix_digest());
    assert_ne!(digests[0], digests[1], "the control");
    let hole = (0, 10_000, Some(HoleReason::WrittenAgain));
    assert_eq!(audited(&rig).await, (vec![hole], vec![]));
}

/// A range with what the audit says of it.
type Listed = (u64, u64, Option<HoleReason>);

/// The ranges that the audit lists: those that failed and are archived nowhere,
/// and the undecided ones.
async fn audited(rig: &Rig) -> (Vec<Listed>, Vec<Listed>) {
    let units = crate::coverage::audit(rig.rows().await);
    let of = |holes: &dyn Fn(&crate::coverage::UnitReport) -> Vec<Listed>| {
        units.iter().flat_map(holes).collect::<Vec<_>>()
    };
    let ranges = |holes: &[crate::coverage::Hole]| {
        let ranges = holes.iter().map(|hole| (hole.start, hole.end, hole.reason));
        ranges.collect::<Vec<_>>()
    };
    (
        of(&|unit| ranges(&unit.failed_holes)),
        of(&|unit| ranges(&unit.undecided)),
    )
}

/// A file was written again, and what is archived of the range since has neither
/// a digest nor a time at which its file was made: only its pages are those of the
/// first content. While a row shows that a later read `found` other bytes, the
/// range of the first content is not archived: its row stays open, each start names
/// it, and the audit calls it a hole. Without that the pages are all there is, and
/// the range is closed as one that is not proven.
#[tokio::test]
async fn a_range_that_was_written_again_is_not_archived_by_its_pages() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        for found in [true, false] {
            let at = format!("{source:?}, other bytes were found: {found}");
            let lines = if source == Source::WholeFile { 1 } else { 3 };
            let mut rig = two_contents(source, "owed-again-by-pages", lines, false).await;
            rig.engine().owed.put_off();
            let_in(&rig.path(APP));
            rig.write(APP, "above", 3).await;
            rig.passes_until("the lines above are archived", |rows| {
                rows.iter().any(|r| r.state == BatchState::SourceCommitted)
            })
            .await;
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, ["failed"], "{at}: the control");
            let rows = rows_in_order(&rig).await;
            let (first, second) = (&rows[0], &rows[1]);
            rig.stop();
            let mut sql = String::new();
            for row in &rows {
                let mut end = row.progress_end.clone().with_born(None);
                if !found && row.batch_id == second.batch_id {
                    end = end.with_prefix_digest(None);
                }
                sql += &with_end(row, &end);
                if row.state != BatchState::SourceCommitted {
                    sql += &without_object(row);
                }
            }
            change_ledger(&rig.cfg, sql).await;

            let (logs, _capturing) = CapturedLogs::start_at(tracing::Level::INFO);
            let said = |phrase: &str| {
                let lines = logs.lines();
                lines.iter().filter(|line| line.contains(phrase)).count()
            };
            for start in 1..=2 {
                let at = format!("{at}, start {start}");
                let counted = rig.refused();
                rig.start().await;
                rig.settle().await;
                assert_eq!(rig.refused(), counted + u64::from(found), "{at}");
                assert_eq!(rig.lines_lost().await, ["failed"], "{at}");
                assert_eq!(rig.rows().await.len(), rows.len(), "{at}: read again");
                let open = usize::from(found) * 2;
                assert_eq!(rig.failed_rows().await, open, "{at}: open rows");
                let now = rig.rows().await;
                for before in [first, second] {
                    let row = now.iter().find(|row| row.batch_id == before.batch_id);
                    let error = &row.expect("the row").error_message;
                    let unchanged = *error == before.error_message;
                    assert_eq!(unchanged, found, "{at}: {error:?}");
                }
                let (holes, undecided) = if found {
                    (vec![(0, 15_000, Some(HoleReason::WrittenAgain))], vec![])
                } else {
                    (vec![], vec![(0, 15_000, None)])
                };
                assert_eq!(audited(&rig).await, (holes, undecided), "{at}");
                rig.stop();
            }
            let closed = said("is taken as archived, without proof: batch");
            assert_eq!(closed, if found { 0 } else { 2 }, "{at}");
            let stays = said("is taken as archived, without proof, and its row stays open");
            assert_eq!(stays, if found { 2 } else { 0 }, "{at}");
        }
    }
}

/// The bytes between the two pages of a range are not those that are archived, and
/// a start closes the range by its pages, without proof. The file can then be the
/// only copy of them. `delete_after_commit` does not go by the rows: it compares all
/// bytes with the digest of the last batch, and leaves a file whose batch has none.
/// The file has the times that the batch recorded, so nothing else keeps it.
///
/// That digest is of the bytes that were read below the end, not of those that were
/// archived. So the comparison alone would pass a file whose failed bytes are in
/// the digest of a later row. A range that is handed back to the cursor drops the
/// digests above its start, so later rows are of the bytes that were read again.
/// After a start a file with another ctime than the last batch recorded is compared
/// and never deleted. Without a digest a file is kept, as one that cannot be proven.
///
/// Here the digest is of the archived bytes and the file has others, or there is
/// none. A digest over bytes that were read and not archived is not tested here.
#[tokio::test]
async fn a_file_whose_range_was_closed_by_its_pages_is_not_deleted() {
    const DELETED: &str = "";
    for source in [Source::File, Source::WholeFile] {
        // Whether the file holds what is archived, whether the batch has a digest,
        // and why the file is kept.
        for (same, digest, kept) in [
            (true, true, DELETED),
            (
                false,
                true,
                "its 15000 bytes are not the ones that were archived",
            ),
            (
                false,
                false,
                "nothing recorded a digest of the 15000 bytes that were archived",
            ),
        ] {
            let at = format!("{source:?}, the archived bytes: {same}, a digest: {digest}");
            let mut rig = rig(source, "owed-deleted-by-pages", 100).await;
            rig.hold_no_file();
            three_lines(&mut rig).await;
            let path = rig.path(APP);
            let first = std::fs::read(&path).unwrap();
            let second = with_another_middle(&mut rig);
            let rewrite = Box::new(|| write_again(&path, &second));
            rig.fail_batches(1, Some(rewrite)).await;
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, ["failed"], "{at}: the control");
            let rows = rows_in_order(&rig).await;
            let states: Vec<_> = rows.iter().map(|row| row.state).collect();
            assert_eq!(states.len(), 2, "{at}: the control: {states:?}");
            assert_eq!(states[1], BatchState::SourceCommitted, "{at}: the control");
            rig.stop();

            if !same {
                write_again(&path, &first);
            }
            let file = std::fs::metadata(&path).unwrap();
            let modified = chrono::DateTime::<Utc>::from(file.modified().unwrap());
            let changed = {
                use std::os::unix::fs::MetadataExt;
                chrono::DateTime::from_timestamp(file.ctime(), file.ctime_nsec() as u32)
            };
            let changed = changed.expect("a time").to_rfc3339();
            let mut sql = String::new();
            for row in &rows {
                let is_archived = row.state == BatchState::SourceCommitted;
                let mut end = row.progress_end.clone().with_born(None);
                if !is_archived || !digest {
                    end = end.with_prefix_digest(None);
                }
                if let ProgressMarker::File { mtime, ctime, .. } = &mut end {
                    if is_archived {
                        *mtime = modified.to_rfc3339();
                        *ctime = Some(changed.clone());
                    }
                }
                sql += &with_end(row, &end);
                if !is_archived {
                    sql += &without_object(row);
                }
            }
            change_ledger(&rig.cfg, sql).await;

            deleting(&mut rig.cfg);
            let (logs, _capturing) = CapturedLogs::start_at(tracing::Level::INFO);
            let said = |phrase: &str| logs.lines().iter().any(|line| line.contains(phrase));
            rig.start().await;
            let deadline = Instant::now() + Duration::from_secs(60);
            while path.exists() && (kept == DELETED || !said(kept)) {
                let lines = logs.lines().join("\n");
                assert!(Instant::now() < deadline, "{at}: {lines}");
                let _ = Box::pin(rig.engine().run_source(SourceType::File, true)).await;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            rig.settle().await;
            let by_pages = "is taken as archived, without proof: batch";
            assert!(said(by_pages), "{at}: the control");
            assert_eq!(rig.failed_rows().await, 0, "{at}: the control");
            assert_eq!(rig.rows().await.len(), rows.len(), "{at}: read again");
            if kept == DELETED {
                assert!(!path.exists(), "{at}: the control: it is deleted");
            } else {
                let now = std::fs::read(&path).expect("the only copy was deleted");
                assert!(now == first, "{at}: other bytes");
            }
        }
    }
}

/// Batches of one file end in any order. One that was read before another and
/// fails after it does not say what the file held last. Its range is not taken
/// for archived by a commit that has no digest.
#[test]
fn a_batch_that_fails_late_is_not_the_last_read() {
    let end = |bytes: &[u8]| {
        let mut chain = vtop_core::checksum::PrefixChain::new();
        chain.update(bytes);
        let of = ProgressMarker::File {
            path: "/var/log/app.log".into(),
            inode: Some(7),
            start_byte: 0,
            end_byte: 5,
            file_size: 5,
            mtime: String::new(),
            content_fingerprint: None,
            tail_fingerprint: None,
            ctime: None,
            prefix_digest: None,
            born: None,
        };
        of.with_prefix_digest(Some(chain.digest()))
    };
    let (first, second) = (end(b"first"), end(b"other"));
    for late in [false, true] {
        let mut owed = OwedRanges::default();
        let (one, two) = (owed.number_read(), owed.number_read());
        let mut failed = [(&first, one), (&second, two)];
        if late {
            failed.reverse();
        }
        for (end, number) in failed {
            owed.was_read(end, number);
        }
        assert!(owed.is_outdated(&first), "late: {late}");
        assert!(!owed.is_outdated(&second), "late: {late}");
        for end in [&first, &second] {
            let window = RecordedWindow {
                start: first.clone(),
                end: end.clone(),
                sealed_at: None,
                digest: None,
                object_uri: None,
                batch_id: None,
                record_count: None,
                bounded: false,
                above_replay: false,
            };
            owed.await_reread(window, Vec::new());
        }
        let archived = owed.committed(&first.clone().with_prefix_digest(None));
        let ends: Vec<_> = archived.iter().map(|window| &window.end).collect();
        assert_eq!(ends, [&second], "late: {late}: its file is let go");
        let count = owed.count(&SourceType::File, &LateRows::default());
        assert_eq!(count, 1, "late: {late}: the first");
    }
}

/// A range fails, and its file is written again in place before it can be read
/// again, with the same first and last page. What is archived up to the same byte
/// is not the range: its loss is named and counted, and by the next start as well.
#[tokio::test]
async fn a_range_whose_file_was_written_again_between_its_pages_is_named() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let mut rig = rig(source, "owed-other-middle", 100).await;
        rig.hold_no_file();
        three_lines(&mut rig).await;
        let path = rig.path(APP);
        rig.fail_batches(1, Some(Box::new(move || lock_out(&path))))
            .await;
        let owed = rig.engine().ranges_owed(&SourceType::File);
        assert_eq!(owed, 1, "{source:?}");
        let_in(&rig.path(APP));
        let second = with_another_middle(&mut rig);
        write_again(&rig.path(APP), &second);
        rig.heard();
        for start in 0..=2 {
            let counted = rig.refused();
            if start > 0 {
                rig.restart().await;
            }
            rig.settle().await;
            assert_eq!(rig.lines_lost().await, ["failed"], "{source:?}");
            let refused = rig.refused() - counted;
            assert_eq!(refused, 1, "{source:?}: start {start}: not counted");
            let is_named = rig.heard().names_a_loss();
            assert!(is_named, "{source:?}: start {start}: not named");
            assert_eq!(rig.rows().await.len(), 2, "{source:?}: read again");
        }
        rig.row_of(0, BatchState::ReplayRequired).await;
        rig.row_of(0, BatchState::SourceCommitted).await;
    }
}

/// With `delete_after_commit` a range that is read again while the engine runs has
/// a digest too, though it does not begin at the first byte. It is another one if
/// the file was changed in between, as when a part that was still empty is filled:
/// each start names the range, and the file is never deleted. Without a change the
/// start closes the row, and the file goes.
#[tokio::test]
async fn a_file_that_was_changed_before_its_range_was_read_again_is_kept() {
    for source in [Source::File, Source::WholeFile] {
        for changed in [false, true] {
            let at = format!("{source:?}, changed: {changed}");
            let mut rig = Rig::new(source, "owed-filled", &[APP], |cfg| {
                deleting(cfg);
                cfg.batching.max_records = 100;
                // Not before the starts below.
                cfg.sources.file.as_mut().unwrap().delete_quiet_seconds = 3_600;
            })
            .await;
            rig.write_lines(APP, "head", 1, 5_000).await;
            rig.settle().await;
            for group in ["failed", "tail"] {
                rig.write_lines(APP, group, 1, 5_000).await;
            }
            let path = rig.path(APP);
            let change = changed.then(|| {
                let second = with_another_middle(&mut rig);
                let path = path.clone();
                Box::new(move || write_again(&path, &second)) as Box<dyn FnOnce()>
            });
            rig.fail_batches(1, change).await;
            rig.settle().await;
            let failed = rig.row_of(5_000, BatchState::ReplayRequired).await;
            let then = rig.row_of(5_000, BatchState::SourceCommitted).await;
            let ends = [&failed.progress_end, &then.progress_end];
            let pages = ends.map(|end| (end.content_fingerprint(), end.tail_fingerprint()));
            assert_eq!(pages[0], pages[1], "{at}: the control");
            let digests = ends.map(|end| end.prefix_digest().expect("a digest"));
            assert_eq!(digests[0] == digests[1], !changed, "{at}: the control");
            let lost: &[&str] = if changed { &["failed"] } else { &[] };
            assert_eq!(rig.lines_lost().await, lost, "{at}");
            assert!(path.exists(), "{at}: the control");
            rig.stop();
            rig.cfg.sources.file.as_mut().unwrap().delete_quiet_seconds = 0;
            for start in 1..=2 {
                rig.heard();
                let (counted, said) = (rig.refused(), times(&rig, MAY_BE_MISSING));
                rig.start().await;
                rig.settle().await;
                let named = usize::from(changed);
                assert_eq!(rig.refused(), counted + named as u64, "{at}: start {start}");
                let said = times(&rig, MAY_BE_MISSING) - said;
                assert_eq!(said, named, "{at}: start {start}");
                assert_eq!(rig.heard().names_a_loss(), changed, "{at}: start {start}");
                assert_eq!(path.exists(), changed, "{at}: start {start}");
                rig.stop();
            }
        }
    }
}

/// What a read of a gap goes on from is the digest in the rows that end where the
/// gap begins. At the start of the range that failed those from before it count,
/// further on those from after it. If they do not agree, or one has no digest, there
/// is none: with a wrong one `delete_after_commit` could take a file for archived
/// that is not.
#[tokio::test]
async fn the_digest_below_a_gap_is_what_all_rows_there_say() {
    const START: u64 = 100;
    const WITHIN: u64 = 140;
    const BEFORE: &str = "2027-01-01T00:00:00Z";
    const FAILED: &str = "2027-01-02T00:00:00Z";
    const AFTER: &str = "2027-01-03T00:00:00Z";
    let (a, b) = (Some('a'), Some('b'));
    let cases = [
        ("one before", START, vec![(BEFORE, a), (AFTER, b)], a),
        ("two alike", START, vec![(BEFORE, a), (BEFORE, a)], a),
        (
            "two that differ",
            START,
            vec![(BEFORE, a), (BEFORE, b)],
            None,
        ),
        (
            "one without",
            START,
            vec![(BEFORE, a), (BEFORE, None)],
            None,
        ),
        ("only one after", START, vec![(AFTER, b)], b),
        ("within", WITHIN, vec![(BEFORE, a), (AFTER, b)], b),
        ("no row", WITHIN, vec![], None),
    ];
    let mut rig = Rig::new(Source::File, "owed-below", &[APP], |cfg| {
        deleting(cfg);
        cfg.sources.file.as_mut().unwrap().delete_quiet_seconds = 3_600;
    })
    .await;
    rig.write(APP, "row", 2).await;
    rig.settle().await;
    let row = rig.rows().await.remove(0);
    let digest = |of: char| PrefixDigest {
        block: vtop_core::checksum::PREFIX_BLOCK,
        chain: of.to_string().repeat(64),
        sha256: of.to_string().repeat(64),
    };
    for (nth, (case, at, rows, wanted)) in (1_u64..).zip(cases) {
        let marker = |from: u64, to: u64, of: Option<char>| {
            let mut marker = row.progress_end.clone().with_prefix_digest(of.map(digest));
            let ProgressMarker::File {
                inode,
                start_byte,
                end_byte,
                ..
            } = &mut marker
            else {
                panic!("a file's: {marker:?}");
            };
            // A file of its own for each case.
            (*inode, *start_byte, *end_byte) = (Some(nth), from, to);
            marker
        };
        let mut below = row.clone();
        (below.state, below.resume) = (BatchState::Batching, None);
        (below.object_uri, below.object_sha256) = (None, None);
        below.progress_start = marker(0, 0, None);
        for (n, (created_at, of)) in rows.into_iter().enumerate() {
            below.batch_id = format!("below-{nth}-{n}");
            below.created_at = created_at.to_owned();
            below.progress_end = marker(0, at, of);
            let store = &rig.engine().store;
            store.save_batch_state(&below).await.unwrap();
        }
        let mut window = RecordedWindow::from_row(&below);
        window.start = marker(START, START, None);
        window.end = marker(START, 200, None);
        let failed = (FAILED, "failed");
        let engine = rig.engine();
        let found = engine.digest_below(&window, at.into(), failed).await;
        assert_eq!(found.unwrap(), wanted.map(digest), "{case}");
        // Committed rows that end there can have been left out, and say otherwise.
        let ledger = FaultyLedger::install(engine, &[]).await;
        ledger.only_part.store(true, Relaxed);
        let found = engine.digest_below(&window, at.into(), failed).await;
        assert_eq!(found.unwrap(), None, "{case}: no committed row was read");
        ledger.only_part.store(false, Relaxed);
    }
    // One that was read tells that all that end there were.
    let digest = row.progress_end.prefix_digest().cloned();
    assert!(digest.is_some(), "it has one: {row:?}");
    let mut window = RecordedWindow::from_row(&row);
    window.start = row.progress_end.clone();
    let at = end_position(&row.progress_end);
    if let ProgressMarker::File { start_byte, .. } = &mut window.start {
        *start_byte = u64::try_from(at).unwrap();
    }
    let engine = rig.engine();
    let ledger = FaultyLedger::install(engine, &[]).await;
    ledger.as_part.store(true, Relaxed);
    let found = engine.digest_below(&window, at, ("9999", "failed")).await;
    assert_eq!(found.unwrap(), digest, "a part with the row");
}

/// The committed rows do not tell a start whether a failed range is archived. The log
/// says so only where the range is read again: not where a start finds in the file that
/// later batches have it, in other parts and too short to be compared by the rows, and
/// not of a range whose file was written again, which is not read for it.
#[tokio::test]
async fn a_range_is_said_to_be_read_again_only_where_it_is() {
    const NOT_KNOWN: &str = "is archived is not known";
    let rig_of = |source, tag| rig(source, tag, 2);
    for source in FILES {
        // Archived in two parts, and the source is past them.
        let at = format!("{source:?}, archived");
        let mut rig = rig_of(source, "owed-said").await;
        for group in ["first", "second"] {
            rig.write(APP, group, 2).await;
            rig.settle().await;
        }
        let first = rig.row_of(0, BatchState::SourceCommitted).await;
        let above = end_position(&first.progress_end);
        let second = rig.row_of(above, BatchState::SourceCommitted).await;
        let mut failed = BatchRecord {
            batch_id: "failed".to_owned(),
            created_at: "2020-01-01T00:00:00.000000000+00:00".to_owned(),
            object_sha256: None,
            progress_start: first.progress_start.clone(),
            ..second
        };
        let (ProgressMarker::File { start_byte, .. }
        | ProgressMarker::SyslogSpool { start_byte, .. }) = &mut failed.progress_end
        else {
            panic!("{at}: not a file");
        };
        *start_byte = 0;
        rig.leave_a_failed_row(&failed).await;
        rig.stop();
        let mut engine = rig.new_engine().await;
        let ledger = FaultyLedger::install(&mut engine, &[]).await;
        ledger.as_part.store(true, Relaxed);
        ledger.by_time.store(true, Relaxed);
        rig.recover(engine).await;
        let alone = rig.engine().archived_since(&failed).await.unwrap();
        assert_eq!(alone, Archived::NotKnown, "{at}: the control");
        let row = rig.row_of(0, BatchState::Superseded).await;
        assert_eq!(row.batch_id, "failed", "{at}");
        rig.settle().await;
        assert_eq!(times(&rig, NOT_KNOWN), 0, "{at}");
        rig.assert_once(&at).await;

        // The same, and a later try found other bytes. A spool does not record them.
        if source != Source::SyslogSpool {
            let at = format!("{source:?}, written again");
            let digest = PrefixDigest {
                block: vtop_core::checksum::PREFIX_BLOCK,
                chain: "b".repeat(64),
                sha256: "b".repeat(64),
            };
            let end = failed.progress_end.clone();
            let earlier = BatchRecord {
                batch_id: "failed-earlier".to_owned(),
                ..failed.clone()
            };
            let later = BatchRecord {
                batch_id: "failed-later".to_owned(),
                created_at: "2021-01-01T00:00:00.000000000+00:00".to_owned(),
                progress_end: end.with_prefix_digest(Some(digest)),
                ..failed
            };
            for row in [&earlier, &later] {
                rig.leave_a_failed_row(row).await;
            }
            rig.stop();
            let mut engine = rig.new_engine().await;
            let ledger = FaultyLedger::install(&mut engine, &[]).await;
            ledger.as_part.store(true, Relaxed);
            rig.recover(engine).await;
            let alone = rig.engine().archived_since(&earlier).await.unwrap();
            assert_eq!(alone, Archived::NotKnown, "{at}: the control");
            let mut lines = rig.logs.lines();
            lines.retain(|line| line.contains(NOT_KNOWN) && line.contains("failed-earlier"));
            assert_eq!(lines, Vec::<String>::new(), "{at}");
        }

        // Not archived, and the source is not past it.
        let at = format!("{source:?}, handed back");
        let mut rig = rig_of(source, "owed-said-back").await;
        rig.write(APP, "failed", 2).await;
        rig.fail_batches(1, None).await;
        rig.stop();
        let mut engine = rig.new_engine().await;
        let ledger = FaultyLedger::install(&mut engine, &[]).await;
        ledger.only_part.store(true, Relaxed);
        rig.recover(engine).await;
        assert_eq!(times(&rig, NOT_KNOWN), 1, "{at}");
        rig.settle().await;
        rig.assert_once(&at).await;
    }
}

/// When the re-read of a file stops, its failed ranges are those that no committed
/// batch has: the ones with an open row, and the ones that were handed back. Of a
/// range that is archived only the rows of other attempts are left. What failed of
/// another file, and what did not fail, is not among them.
#[tokio::test]
async fn the_failed_ranges_of_a_file_are_those_that_no_batch_has() {
    use BatchState::*;
    const FAILED: &[BatchState] = &[Sealed, Failed];
    const ARCHIVED: &[BatchState] = &[
        Sealed,
        Compressed,
        Checksummed,
        ObjectUploaded,
        ManifestUploaded,
        Verified,
        SourceCommitted,
    ];
    let mut rig = Rig::new(Source::File, "owed-failed", &[APP], |_| ()).await;
    rig.write(APP, "row", 2).await;
    rig.settle().await;
    let template = rig.rows().await.remove(0);
    let app = &*template.source_name;
    let store = rig.engine().store.clone();
    let mut kept = Vec::new();
    for (id, path, range, day, states) in [
        ("open", app, 0..100, 1, FAILED),
        ("closed", app, 100..200, 1, FAILED),
        ("its copy", app, 100..200, 2, ARCHIVED),
        ("known", app, 200..300, 1, FAILED),
        ("its copy too", app, 200..300, 2, ARCHIVED),
        ("not failed", app, 300..400, 1, &ARCHIVED[..6]),
        ("other", "/other.log", 0..100, 1, FAILED),
    ] {
        let marker = |to: u64| {
            let of = char::from_digit(u32::try_from(to / 100).unwrap(), 10).unwrap();
            let digest = PrefixDigest {
                block: vtop_core::checksum::PREFIX_BLOCK,
                chain: of.to_string().repeat(64),
                sha256: of.to_string().repeat(64),
            };
            let marker = template.progress_end.clone();
            let mut marker = marker.with_prefix_digest(Some(digest));
            let ProgressMarker::File {
                path: at,
                inode,
                start_byte,
                end_byte,
                ..
            } = &mut marker
            else {
                panic!("a file's: {marker:?}");
            };
            (*at, *inode, *start_byte, *end_byte) = (path.to_owned(), Some(1), range.start, to);
            marker
        };
        let mut row = template.clone();
        (row.batch_id, row.source_name) = (id.to_owned(), path.to_owned());
        (row.progress_start, row.progress_end) = (marker(range.start), marker(range.end));
        (row.state, row.resume) = (Batching, None);
        (row.object_uri, row.object_sha256) = (None, None);
        row.created_at = format!("2027-01-0{day}T00:00:00Z");
        store.save_batch_state(&row).await.unwrap();
        for state in states {
            let nothing = BatchPatch::default();
            let written = store.update_batch_state(id, *state, &nothing).await;
            written.unwrap_or_else(|e| panic!("{id}: {state:?}: {e}"));
        }
        kept.push(row);
    }
    let window = |id: &str| {
        let row = kept.iter().find(|row| row.batch_id == id).unwrap();
        RecordedWindow::from_row(row)
    };
    let owed = &mut rig.engine().owed;
    for (id, more) in [("closed", Some("no row")), ("known", None), ("other", None)] {
        let rows = [Some(id), more].into_iter().flatten().map(str::to_owned);
        owed.await_reread(window(id), rows.collect());
    }

    let found = rig.engine().failed_ranges_of(&SourceType::File, app).await;
    let missing = found.missing.iter();
    let mut missing: Vec<_> = missing
        .map(|(window, rows)| (start_position(&window.start), rows.join(", ")))
        .collect();
    missing.sort();
    let wanted = [(0, "open"), (100, "no row")];
    assert_eq!(missing, wanted.map(|(at, rows)| (at, rows.to_owned())));

    // The two lines that are archived end at byte 40.
    let files = rig.engine().adapters.get(&SourceType::File).unwrap();
    for (at, reads_it) in [(39, false), (40, true), (41, true)] {
        let mut start = template.progress_end.clone();
        if let ProgressMarker::File { start_byte, .. } = &mut start {
            *start_byte = at;
        }
        let mut window = window("open");
        window.start = start;
        assert_eq!(is_read_again(&**files, &window), reads_it, "{at}");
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
    for by_pages in [false, true] {
        a_start_while_the_file_is_locked(by_pages).await;
    }
}

/// If the range is taken for archived `by_pages` alone, the log says that.
async fn a_start_while_the_file_is_locked(by_pages: bool) {
    let mut rig = rig(Source::File, "owed-rest", 2).await;
    rig.write_lines(APP, "failed", 2, 5_000).await;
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
    if by_pages {
        rig.only_pages_in_open_rows().await;
    }
    let rotated = rig.path("app.log.1");
    lock_out(&rotated);
    rig.write(APP, "new", 2).await;
    rig.start().await;
    rig.settle().await;
    rig.row_of(0, BatchState::ReplayRequired).await;
    let archived = "is archived, but its file cannot be opened now";
    let taken = "is taken as archived, without proof, but its file cannot be opened now";
    let said = [archived, taken].map(|phrase| times(&rig, phrase));
    assert_eq!(said, [usize::from(!by_pages), usize::from(by_pages)]);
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

/// A batch fails after its file was renamed and a new one is at the path, and
/// the directory cannot be listed at that moment. The range is owed, and not
/// given up as one whose file was replaced.
#[tokio::test]
async fn a_range_whose_directory_cannot_be_listed_is_archived_later() {
    use std::os::unix::fs::PermissionsExt;
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let mut rig = rig(source, "owed-unlisted", 100).await;
        rig.hold_no_file();
        rig.write(APP, "failed", 2).await;
        let (path, dir) = (rig.path(APP), rig.dir.path().join("src"));
        let new = format!("new {:04} x", rig.written.len());
        rig.written.push(("new", new.clone()));
        let closed = dir.clone();
        let change = move || {
            rotate(&path);
            std::fs::write(&path, format!("{new}\n")).unwrap();
            // Its files can be opened by name.
            std::fs::set_permissions(&closed, std::fs::Permissions::from_mode(0o311)).unwrap();
        };
        rig.fail_batches(1, Some(Box::new(change))).await;
        let_in(&dir);
        let (refused, owed) = (rig.refused(), rig.engine().ranges_owed(&SourceType::File));
        assert_eq!((refused, owed), (0, 1), "{source:?}: given up");
        assert!(times(&rig, "cannot be listed") > 0, "{source:?}");
        // The renamed file is found now, and read again through a descriptor
        // that is kept: without room for one the range waits, however often it
        // is tried.
        rig.settle().await;
        assert_eq!(rig.engine().ranges_owed(&SourceType::File), 1, "{source:?}");
        assert_eq!(rig.lines_lost().await, ["failed"], "{source:?}: only that");
        rig.make_room();
        rig.settle().await;
        assert_eq!(rig.engine().ranges_owed(&SourceType::File), 0, "{source:?}");
        assert_eq!(rig.refused(), 0, "{source:?}");
        rig.assert_once(&format!("{source:?}")).await;
    }
}

/// The engine keeps as many descriptors as it may, all on files that are
/// archived: one of them gives way to the renamed file of an owed range.
#[tokio::test]
async fn an_owed_range_takes_the_place_of_a_file_that_is_archived() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let mut rig = Rig::new(source, "owed-places", &["*.log"], |_| {}).await;
        rig.hold_no_file();
        rig.write(APP, "failed", 2).await;
        let path = rig.path(APP);
        rig.fail_batches(1, Some(Box::new(move || lock_out(&path))))
            .await;
        assert_eq!(rig.engine().ranges_owed(&SourceType::File), 1, "{source:?}");
        rotate(&rig.path(APP));
        rig.files().unwrap().hold_at_most(2);
        for (name, group) in [("one.log", "one"), ("two.log", "two")] {
            rig.write(name, group, 1).await;
        }
        // Renamed, and still closed.
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, ["failed"], "{source:?}: archived");
        assert_eq!(rig.engine().ranges_owed(&SourceType::File), 1, "{source:?}");
        let_in(&rig.path("app.log.1"));
        rig.settle().await;
        assert_eq!(rig.engine().ranges_owed(&SourceType::File), 0, "{source:?}");
        assert_eq!(rig.refused(), 0, "{source:?}");
        rig.assert_once(&format!("{source:?}")).await;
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

/// A ledger that cannot be read has not said that it has no row of the range.
#[tokio::test]
async fn a_stop_does_not_deny_a_row_when_the_ledger_cannot_be_read() {
    const NOT_KNOWN: &str = "the state store could not be read for a row of it";
    for source in [Source::File, Source::WholeFile] {
        let mut rig = without_a_row(source, "owed-unreadable", false).await;
        rig.files()
            .unwrap()
            .fail_rereads(usize::MAX, Duration::ZERO);
        let _ = rig.pass(true).await;
        assert_eq!(rig.engine().ranges_owed(&SourceType::File), 1, "{source:?}");
        rig.sql(format!(
            "INSERT INTO batches (batch_id, tenant, source_type, source_name, format, state, \
             progress_start_json, progress_end_json, created_at, updated_at) VALUES \
             ('by-hand-{source:?}', 'default', 'file', 'app', 'raw', 'batching', '[]', '[]', \
             '2026-07-01T10:00:00.000000+00:00', '2026-07-01T10:00:00.000000+00:00')"
        ))
        .await;
        rig.engine().report_owed_without_a_row().await;
        assert_eq!(times(&rig, NO_ROW), 0, "{source:?}");
        assert_eq!(times(&rig, NOT_KNOWN), 1, "{source:?}");
        assert_eq!(rig.refused(), 1, "{source:?}: counted, as without a row");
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
/// below the byte the copy is resumed at. Batches are of `lines` lines.
async fn a_copy_whose_batch_failed(source: Source, tag: &str, lines: usize) -> Rig {
    let mut rig = Rig::new(source, tag, &["app.log*"], |cfg| {
        cfg.batching.max_records = lines;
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
        let mut rig = a_copy_whose_batch_failed(source, "owed-recognised-within", 100).await;
        rig.stop();
        rig.start().await;
        let _ = rig.pass(true).await;
        rig.assert_once(&at).await;
        let failed = rig.failed_rows().await;
        assert_eq!(failed, 0, "{at}: closed with the commit of the rest");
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
/// copy has a position of its own by then. The next start looks at it once more
/// for its open row, finds the first lines under the first name, and closes the
/// row.
#[tokio::test]
async fn a_stop_before_the_row_of_a_recognised_copy_is_closed_loses_nothing() {
    for source in [Source::File, Source::WholeFile] {
        for committed in [false, true] {
            let at = format!("{source:?}, the rest is committed: {committed}");
            let tag = format!("owed-recognised-stop-{committed}");
            let mut rig = a_copy_whose_batch_failed(source, &tag, 100).await;
            rig.stop();
            rig.start().await;
            if committed {
                // It tries again for as long as it runs.
                let write = [LedgerWrite::To(BatchState::Superseded); 100];
                FaultyLedger::install(rig.engine(), &write).await;
                rig.settle().await;
                rig.assert_once(&at).await;
                assert_eq!(times(&rig, "could not be closed"), 1, "{at}: said once");
            }
            assert_eq!(rig.failed_rows().await, 1, "{at}");
            for start in 1..=2 {
                let at = format!("{at}, start {start}");
                rig.stop();
                rig.start().await;
                rig.settle().await;
                rig.assert_once(&at).await;
                assert_eq!(rig.failed_rows().await, 0, "{at}");
                let hashed = rig.files().unwrap().files_hashed();
                assert_eq!(hashed, usize::from(start == 1), "{at}: once, and only then");
            }
            assert_eq!(rig.refused(), 0, "{at}");
        }
    }
}

/// ... and when rows that lie wholly below that byte are open too: the copy could
/// not be opened at the first start, and the ledger refused to close them after.
#[tokio::test]
async fn a_stop_before_the_rows_below_a_recognised_copy_are_closed_archives_all_once() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = a_copy_with_whole_batches_below(source, "owed-recognised-below-stop").await;
        let path = rig.path("app.log.1");
        let closed = path.clone();
        rig.start_and(move || lock_out(&closed)).await;
        let_in(&path);
        let write = [LedgerWrite::To(BatchState::Superseded); 100];
        FaultyLedger::install(rig.engine(), &write).await;
        rig.settle().await;
        rig.assert_once(&at).await;
        assert_eq!(rig.failed_rows().await, 3, "{at}: the control");
        rig.stop();
        rig.start().await;
        let hashed = rig.files().unwrap().files_hashed();
        assert_eq!(hashed, 1, "{at}: three rows, one look at the file");
        rig.settle().await;
        assert_closed_for_good(&mut rig, &at).await;
    }
}

/// ... and when it stops with a part of the rest committed: the row still has
/// lines above the position of the copy, and another row begins there.
#[tokio::test]
async fn a_stop_when_a_part_of_the_rest_of_a_copy_is_archived_archives_all_once() {
    let mut rig = Rig::new(Source::File, "owed-recognised-part", &["app.log*"], |_| ()).await;
    rig.write(APP, "archived", 2).await;
    rig.settle().await;
    std::fs::copy(rig.path(APP), rig.path("app.log.1")).unwrap();
    rig.write("app.log.1", "more", 2).await;
    let file = std::fs::File::options().write(true).open(rig.path(APP));
    file.unwrap().set_len(0).unwrap();
    rig.fail_batches(1, None).await;
    rig.stop();
    rig.cfg.batching.max_records = 1;
    rig.start().await;
    rig.store.refuse_once("-b60-80");
    // One line each.
    for _ in 0..2 {
        let _ = rig.pass(true).await;
    }
    assert!(rig.committed_ranges().await.contains(&(40, 60)));
    assert_eq!(rig.lines_lost().await, ["more (1 of 2)"], "precondition");
    assert_eq!(rig.failed_rows().await, 2, "precondition");
    for start in 1..=2 {
        rig.stop();
        rig.start().await;
        rig.settle().await;
        rig.assert_once(&format!("start {start}")).await;
        // The other one begins where the copy was resumed. As for any range that
        // was read again, the next start closes it.
        assert_eq!(rig.failed_rows().await, 2 - start, "start {start}");
        let hashed = rig.files().unwrap().files_hashed();
        let one = usize::from(start == 1);
        assert_eq!(hashed, one, "start {start}: two rows, one look at the file");
    }
    assert_eq!(rig.refused(), 0);
}

/// ... and when the original goes on after its lines were copied, as after
/// `copytruncate`. Its newest row is of other lines by then, and the first ones
/// of the copy are found among what the original held before.
#[tokio::test]
async fn a_stop_before_the_row_of_a_copy_is_closed_whose_original_goes_on_loses_nothing() {
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = a_copy_whose_batch_failed(source, "owed-recognised-goes-on", 100).await;
        rig.stop();
        rig.start().await;
        let write = [LedgerWrite::To(BatchState::Superseded); 100];
        FaultyLedger::install(rig.engine(), &write).await;
        rig.settle().await;
        rig.write(APP, "fresh", 2).await;
        rig.settle().await;
        rig.assert_once(&at).await;
        assert_eq!(rig.failed_rows().await, 1, "{at}: the control");
        for start in 1..=2 {
            let at = format!("{at}, start {start}");
            rig.stop();
            rig.start().await;
            rig.settle().await;
            rig.assert_once(&at).await;
            assert_eq!(rig.failed_rows().await, 0, "{at}");
            let hashed = rig.files().unwrap().files_hashed();
            assert_eq!(hashed, usize::from(start == 1), "{at}: once, and only then");
        }
        assert_eq!(rig.refused(), 0, "{at}");
    }
}

/// The ledger does not say which files have such a row. All it can save is a
/// duplicate, so the start goes on, and says so.
#[tokio::test]
async fn a_start_goes_on_when_the_ledger_does_not_say_which_files_to_compare() {
    let mut rig = a_copy_whose_batch_failed(Source::File, "owed-recognised-no-word", 100).await;
    rig.stop();
    rig.start().await;
    let write = [LedgerWrite::To(BatchState::Superseded); 100];
    FaultyLedger::install(rig.engine(), &write).await;
    rig.settle().await;
    assert_eq!(rig.failed_rows().await, 1, "the control");
    rig.stop();
    let mut engine = rig.new_engine().await;
    let ledger = FaultyLedger::install(&mut engine, &[]).await;
    ledger
        .no_word
        .store(true, std::sync::atomic::Ordering::Relaxed);
    rig.recover(engine).await;
    let said = "could not be asked of the state store";
    assert_eq!(times(&rig, said), 1);
    assert_eq!(rig.files().unwrap().files_hashed(), 0);
    rig.settle().await;
    assert_eq!(rig.lines_lost().await, Vec::<String>::new());
    let twice = rig.groups(|copies| copies > 1).await;
    assert_eq!(twice, ["archived"], "the first lines, as before v0.13.0");
}

/// The ledger looks at a limited number of rows, so its "no" can be wrong: the
/// failed batch begins above what is archived under the file's own path. That
/// costs one comparison. The file goes on where it was, and nothing is archived
/// twice.
#[tokio::test]
async fn a_wrong_no_of_the_ledger_costs_one_comparison() {
    for source in [Source::File, Source::WholeFile] {
        for wrong in [false, true] {
            let at = format!("{source:?}, wrong: {wrong}");
            let mut rig = a_copy_whose_batch_failed(source, "owed-recognised-no", 100).await;
            rig.stop();
            rig.start().await;
            rig.settle().await;
            rig.assert_once(&at).await;
            assert_eq!(rig.failed_rows().await, 0, "{at}: precondition");
            rig.write("app.log.1", "last", 1).await;
            rig.fail_batches(1, None).await;
            assert_eq!(rig.lines_lost().await, ["last"], "{at}: precondition");
            let before = rig.committed_ranges().await;
            rig.stop();
            let mut engine = rig.new_engine().await;
            let ledger = FaultyLedger::install(&mut engine, &[]).await;
            ledger.only_no.store(wrong, Relaxed);
            rig.recover(engine).await;
            assert_eq!(ledger.words.load(Relaxed), 1, "{at}: one file is asked for");
            let hashed = rig.files().unwrap().files_hashed();
            assert_eq!(hashed, usize::from(wrong), "{at}: compared");
            // As for any range that was read again, the next start closes its row.
            for open in [1, 0] {
                rig.settle().await;
                rig.assert_once(&at).await;
                assert_eq!(rig.failed_rows().await, open, "{at}");
                let mut ranges = rig.committed_ranges().await;
                ranges.retain(|range| !before.contains(range));
                assert_eq!(ranges, [(60, 80)], "{at}: only what failed");
                rig.stop();
                rig.start().await;
            }
        }
    }
}

/// Thousands of files with open rows cost a start one question to the ledger
/// each, however many rows a file has, and each answer is one word: a file that
/// was archived for a year has hundreds of thousands of committed rows below its
/// open one. A file without a position of its own is not asked about.
#[tokio::test]
async fn a_start_asks_the_ledger_once_for_each_file_with_an_open_row() {
    const MANY: u64 = 2_000;
    let mut rig = a_copy_whose_batch_failed(Source::File, "owed-many", 100).await;
    let rows = rig.rows().await;
    let failed = rows
        .iter()
        .find(|row| row.state == BatchState::Failed || row.state == BatchState::ReplayRequired);
    let template = failed.expect("a failed row").clone();
    let engine = rig.engine();
    let memory = vtop_state::connect_state_store("sqlite::memory:")
        .await
        .unwrap();
    engine.store = Arc::from(memory);
    let ledger = FaultyLedger::install(engine, &[]).await;
    let insert = |file: u64, name: &str, range: (u64, u64)| {
        let mut row = template.clone();
        row.batch_id = format!("b-{file}-{name}");
        row.state = BatchState::Batching;
        row.object_uri = None;
        let marker = |marker: &mut ProgressMarker| {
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
            (*path, *inode) = (format!("/logs/{file}"), Some(file));
            (*start_byte, *end_byte) = range;
        };
        marker(&mut row.progress_start);
        marker(&mut row.progress_end);
        row
    };
    for file in 0..MANY {
        for (name, range) in [("first", (0, 60)), ("second", (60, 80))] {
            let row = insert(file, name, range);
            ledger.save_batch_state(&row).await.unwrap();
            ledger.mark_failed(&row.batch_id, "refused").await.unwrap();
        }
        // Every other file has an archived range above, and one of those has
        // one from its first byte on.
        if file % 2 == 0 {
            let from = if file == 0 { 0 } else { 40 };
            let row = insert(file, "above", (from, 60));
            commit(ledger.as_ref(), &row).await;
        }
    }
    let long = MANY;
    for n in 0..300 {
        let row = insert(long, &n.to_string(), (n * 10, n * 10 + 10));
        commit(ledger.as_ref(), &row).await;
    }
    let open = insert(long, "open", (3_000, 3_010));
    ledger.save_batch_state(&open).await.unwrap();
    let begun = begun_below(ledger.as_ref(), |_, inode| inode % 2 == 0).await;
    let begun = begun.unwrap();
    assert_eq!(begun.len() as u64, MANY / 2 - 1, "resumed above their rows");
    assert!(begun.iter().all(|(_, inode)| (1..MANY).contains(inode)));
    let count = |of: &std::sync::atomic::AtomicUsize| of.load(std::sync::atomic::Ordering::Relaxed);
    let asked = count(&ledger.words) as u64;
    assert_eq!(asked, MANY / 2 + 1, "one question a file with a position");
    assert_eq!(count(&ledger.rows_over), 0, "no row is handed over");
}

/// Take `row` through every state to SOURCE_COMMITTED.
async fn commit(ledger: &dyn StateStore, row: &BatchRecord) {
    use BatchState::*;
    ledger.save_batch_state(row).await.unwrap();
    for state in [
        Sealed,
        Compressed,
        Checksummed,
        ObjectUploaded,
        ManifestUploaded,
    ] {
        let patch = BatchPatch::default();
        let id = &row.batch_id;
        ledger.update_batch_state(id, state, &patch).await.unwrap();
    }
    let class = vtop_state::VerificationClass::Strong;
    ledger.mark_verified(&row.batch_id, class).await.unwrap();
    ledger.mark_source_committed(&row.batch_id).await.unwrap();
}

/// The rows that proved the first lines are pruned. Then the lines are archived
/// a second time, and nothing is lost.
#[tokio::test]
async fn a_copy_whose_first_lines_nothing_proves_any_more_is_archived_again() {
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = a_copy_whose_batch_failed(source, "owed-recognised-pruned", 100).await;
        rig.stop();
        rig.start().await;
        let write = [LedgerWrite::To(BatchState::Superseded); 100];
        FaultyLedger::install(rig.engine(), &write).await;
        // The newest row of a path is never pruned.
        rig.write(APP, "new", 1).await;
        rig.settle().await;
        assert_eq!(rig.failed_rows().await, 1, "{at}: precondition");
        let ledger = rig.engine().store.clone();
        let pruned = ledger.prune_committed_history("9999", 100).await.unwrap();
        assert_eq!(pruned, 1, "{at}: the row of the first lines");
        assert_eq!(rig.lines_lost().await, ["archived"], "{at}: by the ledger");
        rig.stop();
        rig.start().await;
        rig.settle().await;
        rig.assert_once(&at).await;
        let hashed = rig.files().unwrap().files_hashed();
        assert_eq!(hashed, 0, "{at}: nothing to compare it with");
        let ranges = rig.committed_ranges().await;
        assert!(ranges.contains(&(0, 40)), "{at}: {ranges:?}");
    }
}

/// `files` files are archived, and a copy of each, with a line more, is not:
/// its only batch failed ([`a_copy_whose_batch_failed`]).
async fn copies_whose_batches_failed(source: Source, tag: &str, files: usize) -> Rig {
    let mut rig = Rig::new(source, tag, &["app-*"], |_| ()).await;
    for n in 0..files {
        rig.write(&nth(n), "archived", 2).await;
    }
    rig.settle().await;
    for n in 0..files {
        let copy = format!("{}.1", nth(n));
        std::fs::copy(rig.path(&nth(n)), rig.path(&copy)).unwrap();
        rig.write(&copy, "more", 1).await;
        let file = std::fs::File::options().write(true).open(rig.path(&nth(n)));
        file.unwrap().set_len(0).unwrap();
    }
    rig.fail_batches(files, None).await;
    assert_eq!(rig.lines_lost().await, ["more"], "{source:?}");
    rig
}

/// The row of each copy is closed, and two starts more read nothing again.
async fn assert_closed_for_good(rig: &mut Rig, at: &str) {
    rig.assert_once(at).await;
    let rows =
        rig.rows().await.into_iter().filter(|row| {
            row.source_name.ends_with(".1") && start_position(&row.progress_start) == 0
        });
    let states: Vec<BatchState> = rows.map(|row| row.state).collect();
    let closed = vec![BatchState::Superseded; states.len().max(1)];
    assert_eq!(states, closed, "{at}: not closed");
    let rows = rig.rows().await.len();
    for start in 1..=2 {
        rig.stop();
        rig.start().await;
        rig.settle().await;
        rig.assert_once(&format!("{at}, start {start}")).await;
        assert_eq!(rig.rows().await.len(), rows, "{at}, start {start}");
    }
    assert_eq!(rig.failed_rows().await, 0, "{at}");
}

/// The row of a recognised copy is closed whichever way its rest is archived:
/// by the retry of a commit that the ledger refused, ...
#[tokio::test]
async fn the_row_of_a_recognised_copy_is_closed_by_a_commit_that_is_tried_again() {
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = a_copy_whose_batch_failed(source, "owed-recognised-retry", 100).await;
        rig.stop();
        rig.start().await;
        let write = LedgerWrite::To(BatchState::SourceCommitted);
        FaultyLedger::install(rig.engine(), &[write]).await;
        let _ = rig.pass(true).await;
        assert_eq!(times(&rig, "commit failed after verify"), 1, "{at}");
        let _ = rig.pass(true).await;
        assert_closed_for_good(&mut rig, &at).await;
    }
}

/// ... below the committed position, after later lines were archived, ...
#[tokio::test]
async fn the_row_of_a_recognised_copy_is_closed_by_a_range_archived_late() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        for refused in [false, true] {
            let at = format!("{source:?}, its commit is refused first: {refused}");
            let tag = format!("owed-recognised-late-{refused}");
            let mut rig = a_copy_whose_batch_failed(source, &tag, 3).await;
            rig.stop();
            rig.start().await;
            rig.hold_no_file();
            let failed = rig.failed_rows().await;
            let gate = rig.fail_next();
            let rows = rig.rows().await.len();
            rig.pass_unforced().await;
            for _ in 0..3 {
                if rig.rows().await.len() == rows {
                    rig.write("app.log.1", "rest", 1).await;
                    rig.pass_unforced().await;
                }
            }
            assert_eq!(rig.rows().await.len(), rows + 1, "{at}: one batch");
            let closes = Some(rig.path("app.log.1"));
            rig.commit_past("app.log.1", "above", failed, gate, closes)
                .await;
            let lost = rig.lines_lost().await;
            assert!(lost.contains(&"more".to_owned()), "{at}: {lost:?}");
            if refused {
                let write = LedgerWrite::To(BatchState::SourceCommitted);
                FaultyLedger::install(rig.engine(), &[write]).await;
            }
            let_in(&rig.path("app.log.1"));
            // In one pass: a refused commit is tried again at its end.
            let _ = rig.pass(true).await;
            assert_closed_for_good(&mut rig, &at).await;
        }
    }
}

/// ... and after the range itself was owed for a while.
#[tokio::test]
async fn the_row_of_a_recognised_copy_that_was_owed_is_closed() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = a_copy_whose_batch_failed(source, "owed-recognised-owed", 100).await;
        rig.stop();
        rig.start().await;
        let row = rig.row_of(0, BatchState::Failed).await;
        let window = RecordedWindow::from_row(&row);
        let path = rig.path("app.log.1");
        rig.hold_no_file();
        lock_out(&path);
        let engine = rig.engine();
        let mut adapter = engine.adapters.remove(&SourceType::File).unwrap();
        let refused = "the hand-back is refused";
        let owe = engine.owe(adapter.as_mut(), &window, Vec::new(), &refused, false);
        assert!(Box::pin(owe).await, "{at}");
        engine.adapters.insert(SourceType::File, adapter);
        let _ = rig.pass(true).await;
        assert_eq!(rig.engine().ranges_owed(&SourceType::File), 1, "{at}");
        let_in(&path);
        rig.settle().await;
        assert_eq!(rig.engine().ranges_owed(&SourceType::File), 0, "{at}");
        assert_closed_for_good(&mut rig, &at).await;
    }
}

/// ... and when the copy cannot be opened from the recognition to the
/// hand-back, so that its range is owed from the start.
#[tokio::test]
async fn the_row_of_a_copy_that_is_closed_while_the_engine_starts_is_closed() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = a_copy_whose_batch_failed(source, "owed-recognised-start", 100).await;
        rig.stop();
        let path = rig.path("app.log.1");
        let closed = path.clone();
        rig.start_and(move || lock_out(&closed)).await;
        let rows = rig.rows().await;
        let row = rows.iter().find(|row| row.source_name.ends_with(".1"));
        let recognised = rig.engine().resumes_above(row.expect("its row"));
        assert!(recognised, "{at}: closed before it was recognised");
        assert_eq!(rig.engine().ranges_owed(&SourceType::File), 1, "{at}");
        assert_eq!(rig.engine().owed.to_close(), 1, "{at}: not on the list");
        let_in(&path);
        rig.settle().await;
        assert_eq!(rig.engine().ranges_owed(&SourceType::File), 0, "{at}");
        assert_closed_for_good(&mut rig, &at).await;
    }
}

/// A copy of `archived` and `more` whose three batches failed: two are below the
/// byte that the next start resumes the copy at, and one begins below it. The
/// engine is stopped then.
async fn a_copy_with_whole_batches_below(source: Source, tag: &str) -> Rig {
    let mut rig = Rig::new(source, tag, &["app.log*"], |cfg| {
        // Two lines, or one read of a whole file.
        cfg.batching.max_records = if source == Source::WholeFile { 1 } else { 2 };
    })
    .await;
    rig.write(APP, "archived", 5).await;
    rig.settle().await;
    let text = std::fs::read(rig.path(APP)).unwrap();
    assert_eq!(text.len(), 100, "{source:?}");
    let before = rig.rows().await.len();
    let gate = rig.store.gate("");
    for (n, part) in text.chunks(40).enumerate() {
        rig.store.refuse_once("");
        let copy = std::fs::File::options()
            .create(true)
            .append(true)
            .open(rig.path("app.log.1"));
        std::io::Write::write_all(&mut copy.unwrap(), part).unwrap();
        if part.len() < 40 {
            rig.write("app.log.1", "more", 1).await;
        }
        rig.passes_until("a batch of the copy is sealed", |rows| {
            rows.len() == before + n + 1
        })
        .await;
    }
    let file = std::fs::File::options().write(true).open(rig.path(APP));
    file.unwrap().set_len(0).unwrap();
    // No pass after that: it would read the first one again.
    gate.add_permits(1_000_000);
    // The task of a batch that failed writes FAILED, and then this.
    let again = |row: &BatchRecord| row.state == BatchState::ReplayRequired;
    let deadline = Instant::now() + Duration::from_secs(60);
    while rig.rows().await.iter().filter(|row| again(row)).count() < 3 {
        assert!(Instant::now() < deadline, "{source:?}: not all have failed");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    for start in [0, 40, 80] {
        let row = rig.row_of(start, BatchState::ReplayRequired).await;
        assert!(row.source_name.ends_with(".1"), "{source:?}: {row:?}");
        assert_eq!(end_position(&row.progress_end), start + 40, "{source:?}");
    }
    assert_eq!(rig.lines_lost().await, ["more"], "{source:?}");
    rig.stop();
    rig
}

/// The copy cannot be opened while the engine starts. The rows that lie wholly
/// below the byte it is resumed at are closed too once it can, or the next
/// start would archive their ranges again.
#[tokio::test]
async fn all_rows_below_the_byte_a_closed_copy_is_resumed_at_are_closed() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = a_copy_with_whole_batches_below(source, "owed-recognised-below").await;
        let path = rig.path("app.log.1");
        let closed = path.clone();
        rig.start_and(move || lock_out(&closed)).await;
        assert_eq!(rig.engine().owed.to_close(), 3, "{at}: not on the list");
        assert!(rig.engine().ranges_owed(&SourceType::File) > 0, "{at}");
        let_in(&path);
        rig.settle().await;
        assert_eq!(rig.engine().ranges_owed(&SourceType::File), 0, "{at}");
        assert_eq!(rig.engine().owed.to_close(), 0, "{at}");
        assert_eq!(rig.failed_rows().await, 0, "{at}");
        assert_closed_for_good(&mut rig, &at).await;
    }
}

/// The same when the copy can be opened, and the ledger refuses to close the
/// rows at the start.
#[tokio::test]
async fn rows_that_a_start_could_not_close_are_closed_later() {
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = a_copy_with_whole_batches_below(source, "owed-recognised-refused").await;
        let mut engine = rig.new_engine().await;
        let write = LedgerWrite::To(BatchState::Superseded);
        FaultyLedger::install(&mut engine, &[write; 2]).await;
        rig.recover(engine).await;
        assert_eq!(rig.failed_rows().await, 3, "{at}: the control");
        assert_eq!(rig.engine().owed.to_close(), 3, "{at}: not on the list");
        rig.settle().await;
        assert_eq!(rig.engine().owed.to_close(), 0, "{at}");
        assert_eq!(rig.failed_rows().await, 0, "{at}");
        assert_closed_for_good(&mut rig, &at).await;
    }
}

/// The same when the copy can be opened at the first look of the start, and not
/// any more when its rows are judged. The ledger refuses to record that the range
/// across the byte is read again, too: its row is on the list all the same.
#[tokio::test]
async fn rows_of_a_copy_that_is_closed_between_two_looks_of_a_start_are_closed() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = a_copy_with_whole_batches_below(source, "owed-recognised-between").await;
        let path = rig.path("app.log.1");
        let closed = path.clone();
        let mut engine = rig.new_engine().await;
        // The first row that the start marks is the last one: the two below it
        // are judged after all rows were looked at.
        let write = [LedgerWrite::To(BatchState::Failed)];
        FaultyLedger::install_and(&mut engine, &write, move || lock_out(&closed)).await;
        rig.recover(engine).await;
        let judged_late = times(&rig, "is archived cannot be told now");
        assert_eq!(judged_late, 2, "{at}: the control");
        assert_eq!(rig.engine().owed.to_close(), 3, "{at}: not on the list");
        let_in(&path);
        rig.settle().await;
        assert_eq!(rig.engine().ranges_owed(&SourceType::File), 0, "{at}");
        assert_eq!(rig.engine().owed.to_close(), 0, "{at}");
        assert_eq!(rig.failed_rows().await, 0, "{at}");
        assert_closed_for_good(&mut rig, &at).await;
    }
}

/// A supervisor waits for the flush at a stop: the rows that are to be closed
/// get no more of it than of any pass.
#[tokio::test]
async fn a_stop_gives_the_rows_to_close_the_time_of_a_pass() {
    let mut rig = rig(Source::File, "owed-closing-stop", 2).await;
    for stopping in [false, true] {
        rig.engine().shutting_down = stopping;
        let _ = rig.pass(true).await;
        let owed = &rig.engine().owed;
        let time = if stopping {
            owed.closing_patience
        } else {
            owed.last_patience
        };
        assert_eq!(owed.closing_left, time, "stopping: {stopping}");
        assert!(owed.closing_patience < owed.last_patience);
    }
}

/// The same for a row whose batch was verified and never committed, and whose
/// object is gone at the start: its range is read again too.
#[tokio::test]
async fn the_row_of_a_recognised_copy_whose_object_is_gone_is_closed() {
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let tag = "owed-recognised-object-gone";
        let mut rig = a_copy_whose_batch_failed(source, tag, 100).await;
        let write = LedgerWrite::To(BatchState::SourceCommitted);
        FaultyLedger::install(rig.engine(), &[write; 100]).await;
        rig.settle().await;
        let verified = |row: &&BatchRecord| row.state == BatchState::Verified;
        let rows = rig.rows().await;
        let row = rows.iter().find(verified).expect("verified");
        assert_eq!(start_position(&row.progress_start), 0, "{at}");
        let uri = row.object_uri.clone().unwrap();
        rig.stop();
        rig.store.inner.delete_object(&uri).await.unwrap();
        rig.start().await;
        rig.settle().await;
        let left = rig.rows().await;
        let row = left.iter().find(|left| left.batch_id == row.batch_id);
        let state = row.map(|row| row.state);
        assert_eq!(state, Some(BatchState::Superseded), "{at}: not closed");
        for start in 1..=2 {
            rig.stop();
            rig.start().await;
            rig.settle().await;
            rig.assert_once(&format!("{at}, start {start}")).await;
        }
    }
}

/// ... and when the object store could not be read, at a start or at two: the
/// re-reads of the rest fail as well.
#[tokio::test]
async fn the_rows_of_a_recognised_copy_are_closed_after_the_store_could_not_be_read() {
    for source in [Source::File, Source::WholeFile] {
        for (whole_below, starts) in [(false, 1), (false, 2), (true, 1), (true, 2)] {
            let at = format!("{source:?}, whole batches below: {whole_below}, {starts} starts");
            let tag = format!("owed-recognised-silent-{whole_below}-{starts}");
            let mut rig = if whole_below {
                a_copy_with_whole_batches_below(source, &tag).await
            } else {
                let mut rig = a_copy_whose_batch_failed(source, &tag, 100).await;
                rig.stop();
                rig
            };
            rig.store.silence(Silence::Forbidden, "");
            for start in 1..=starts {
                rig.start().await;
                for _ in 0..3 {
                    let _ = rig.pass(true).await;
                }
                assert_eq!(rig.refused(), 0, "{at}, start {start}");
                if start < starts {
                    rig.stop();
                }
            }
            rig.store.speak();
            rig.settle().await;
            assert_closed_for_good(&mut rig, &at).await;
            assert_eq!(rig.refused(), 0, "{at}");
        }
    }
}

/// The last batch of a copy is VERIFIED, and its object cannot be read at the
/// start. It was made by the engine that had the file before the copy was
/// recognised, and begins with the lines that are archived, or by one that
/// recognised it, and begins above them. It is not given up, also when the copy
/// is gone by then.
#[tokio::test]
async fn a_verified_batch_of_a_recognised_copy_waits_for_the_store() {
    for source in [Source::File, Source::WholeFile] {
        // Recognised and gone: the failed row begins below what is known to be
        // archived, and is given up. That is so without the store.
        for (recognised, is_gone) in [(false, false), (false, true), (true, false)] {
            let at = format!("{source:?}, recognised: {recognised}, gone: {is_gone}");
            let tag = format!("owed-recognised-waits-{recognised}-{is_gone}");
            let mut rig = a_copy_whose_batch_failed(source, &tag, 100).await;
            if recognised {
                rig.stop();
                rig.start().await;
            }
            let write = LedgerWrite::To(BatchState::SourceCommitted);
            FaultyLedger::install(rig.engine(), &[write; 100]).await;
            rig.settle().await;
            let from = if recognised { 40 } else { 0 };
            let row = rig.row_of(from, BatchState::Verified).await;
            rig.stop();
            rig.store.silence(Silence::Forbidden, "");
            if is_gone {
                std::fs::remove_file(rig.path("app.log.1")).unwrap();
            }
            rig.start().await;
            for _ in 0..3 {
                let _ = rig.pass(true).await;
            }
            let now = rig.row_of(from, BatchState::Verified).await;
            assert_eq!(now.batch_id, row.batch_id, "{at}");
            assert_eq!(rig.refused(), 0, "{at}");
            rig.store.speak();
            rig.settle().await;
            Box::pin(rig.ask_until_archived()).await;
            for _ in 1..=2 {
                rig.stop();
                rig.start().await;
                rig.settle().await;
                assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}");
            }
            // The batch begins with lines that are archived, and nothing proves
            // that the re-read of the rest has the bytes of the batch.
            let expected: &[&str] = match (recognised, is_gone) {
                (false, false) => &["archived", "more"],
                (false, true) => &["archived"],
                (true, _) => &[],
            };
            let twice = rig.groups(|copies| copies > 1).await;
            assert_eq!(twice, expected, "{at}: archived twice");
            assert_eq!(rig.refused(), 0, "{at}");
            let rows = rig.rows().await;
            assert!(
                rows.iter().all(|r| r.state.is_terminal()),
                "{at}: {rows:#?}"
            );
        }
    }
}

/// All is archived, and the row is not closed yet when nothing is at the path
/// of the copy: the mount can be away. The engine waits for it, as for the file
/// of a range that is owed, and not for ever.
#[tokio::test]
async fn the_row_of_a_copy_whose_mount_is_away_for_a_while_is_closed() {
    for source in [Source::File, Source::WholeFile] {
        for waits in [true, false] {
            let at = format!("{source:?}, waits: {waits}");
            let tag = format!("owed-recognised-away-{waits}");
            let mut rig = a_copy_whose_batch_failed(source, &tag, 100).await;
            rig.stop();
            rig.start().await;
            rig.hold_no_file();
            let write = LedgerWrite::To(BatchState::Superseded);
            FaultyLedger::install(rig.engine(), &[write]).await;
            let _ = rig.pass(true).await;
            rig.assert_once(&at).await;
            assert_eq!(rig.engine().owed.to_close(), 1, "{at}");
            if !waits {
                rig.engine().owed.gone_for = Duration::ZERO;
            }
            let (here, away) = (rig.path(""), rig.dir.path().join("away"));
            std::fs::rename(&here, &away).unwrap();
            std::fs::create_dir(&here).unwrap();
            for _ in 0..2 {
                let _ = rig.pass(true).await;
            }
            let left = rig.engine().owed.to_close();
            assert_eq!(left, usize::from(waits), "{at}: forgotten, or not");
            std::fs::remove_dir(&here).unwrap();
            std::fs::rename(&away, &here).unwrap();
            let _ = rig.pass(true).await;
            rig.assert_once(&at).await;
            let open = usize::from(!waits);
            assert_eq!(rig.failed_rows().await, open, "{at}");
            if waits {
                assert_closed_for_good(&mut rig, &at).await;
            }
        }
    }
}

/// With `delete_after_commit` no copy is recognised, so no row waits to be
/// closed: what keeps a file from being deleted is not taken back for one.
#[tokio::test]
async fn no_row_waits_to_be_closed_with_delete_after_commit() {
    for source in [Source::File, Source::WholeFile] {
        let mut rig = a_copy_whose_batch_failed(source, "owed-recognised-delete", 100).await;
        rig.stop();
        let file = rig.cfg.sources.file.as_mut().unwrap();
        file.delete_after_commit = true;
        file.delete_without_open_check = true;
        rig.start().await;
        assert_eq!(rig.engine().owed.to_close(), 0, "{source:?}");
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{source:?}");
    }
}

/// The ledger does not answer. A pass asks it once for the rows that are to be
/// closed, and the next one not at all: the files are read meanwhile.
#[tokio::test]
async fn a_ledger_that_hangs_is_asked_once_for_the_rows_to_close() {
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = copies_whose_batches_failed(source, "owed-closing-hangs", 4).await;
        rig.stop();
        rig.start().await;
        let ledger = FaultyLedger::install(rig.engine(), &[]).await;
        *ledger.hangs.lock().unwrap() = Some(Duration::from_millis(50));
        for pass in 1..=2 {
            rig.pass_unforced().await;
            let asked = ledger.asked.lock().unwrap().len();
            assert_eq!(asked, 1, "{at}: asked in all, after pass {pass}");
        }
        assert_eq!(rig.engine().owed.to_close(), 4, "{at}");
        *ledger.hangs.lock().unwrap() = None;
        let _ = rig.pass(true).await;
        assert_eq!(rig.engine().owed.to_close(), 0, "{at}");
        assert_closed_for_good(&mut rig, &at).await;
    }
}

/// More rows than one pass has time for: each pass goes on with those that wait
/// longest, though the earlier ones are due again.
#[tokio::test]
async fn rows_to_close_take_turns_when_a_pass_has_no_time_for_all() {
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = copies_whose_batches_failed(source, "owed-closing-turns", 4).await;
        rig.stop();
        rig.start().await;
        let ledger = FaultyLedger::install(rig.engine(), &[]).await;
        // Time for one.
        let patience = std::mem::replace(
            &mut rig.engine().owed.closing_patience,
            Duration::from_nanos(1),
        );
        for pass in 1..=4 {
            rig.pass_unforced().await;
            rig.engine().owed.a_minute_later();
            let mut asked = ledger.asked.lock().unwrap().clone();
            assert_eq!(asked.len(), pass, "{at}: one row in each pass");
            asked.sort_unstable();
            asked.dedup();
            assert_eq!(asked.len(), pass, "{at}: another one in each pass");
        }
        rig.engine().owed.closing_patience = patience;
        let _ = rig.pass(true).await;
        assert_closed_for_good(&mut rig, &at).await;
    }
}

/// Another engine claimed the row meanwhile. It is left alone, which is said
/// once, and the archive goes on.
#[tokio::test]
async fn a_row_that_another_engine_claimed_is_not_closed() {
    const LEFT: &str = "is left open: ";
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = a_copy_whose_batch_failed(source, "owed-recognised-claimed", 100).await;
        rig.stop();
        rig.start().await;
        // Its own connection: a ledger knows what it has claimed itself.
        let url = rig.cfg.resolve_state_store().unwrap();
        let other = vtop_state::connect_state_store(url.expose_secret()).await;
        let other = other.unwrap();
        let (now, until) = ("2100-01-01T00:00:00+00:00", "2150-01-01T00:00:00+00:00");
        let claimed = other.claim_incomplete_batches("other", now, until).await;
        assert_eq!(claimed.unwrap().len(), 1, "{at}");
        for _ in 0..3 {
            let _ = rig.pass(true).await;
        }
        rig.assert_once(&at).await;
        let row = rig.row_of(0, BatchState::Failed).await;
        assert_eq!(row.owner.as_deref(), Some("other"), "{at}: untouched");
        assert_eq!(times(&rig, LEFT), 1, "{at}: said once");
        assert_eq!(rig.engine().owed.to_close(), 0, "{at}");
    }
    // Of several rows, the others are closed.
    let source = Source::File;
    let mut rig = copies_whose_batches_failed(source, "owed-closing-claimed", 3).await;
    rig.stop();
    rig.start().await;
    let ledger = FaultyLedger::install(rig.engine(), &[]).await;
    let row = rig.row_of(0, BatchState::Failed).await;
    ledger.claimed.lock().unwrap().push(row.batch_id);
    let _ = rig.pass(true).await;
    assert_eq!(rig.engine().owed.to_close(), 0);
    assert_eq!(rig.failed_rows().await, 1, "the claimed one");
    assert_eq!(times(&rig, LEFT), 1);
}

/// The range above was committed, and its row could not be closed. Then another
/// batch of the same range, verified before, turns out to be a copy of it and is
/// retired. The ledger has the range by then, so the row is closed.
#[tokio::test]
async fn the_row_of_a_recognised_copy_is_closed_after_a_commit_that_was_a_copy() {
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = a_copy_whose_batch_failed(source, "owed-recognised-copy", 100).await;
        rig.stop();
        rig.start().await;
        let write = LedgerWrite::To(BatchState::Superseded);
        FaultyLedger::install(rig.engine(), &[write]).await;
        let _ = rig.pass(true).await;
        assert_eq!(rig.engine().owed.to_close(), 1, "{at}: refused once");
        let rows = rig.rows().await;
        let committed = rows.iter().find(|row| {
            row.source_name.ends_with(".1") && row.state == BatchState::SourceCommitted
        });
        let mut copy = committed.expect("the rest is committed").clone();
        copy.batch_id = format!("{}-copy", copy.batch_id);
        copy.state = BatchState::Batching;
        let uri = copy.object_uri.unwrap();
        copy.object_uri = Some(format!("{uri}.{}", copy.batch_id));
        let engine = rig.engine();
        let (id, source_name) = (&copy.batch_id, &copy.source_name);
        let ledger = engine.store.clone();
        ledger.save_batch_state(&copy).await.unwrap();
        use BatchState::*;
        for state in [
            Sealed,
            Compressed,
            Checksummed,
            ObjectUploaded,
            ManifestUploaded,
        ] {
            let patch = BatchPatch::default();
            ledger.update_batch_state(id, state, &patch).await.unwrap();
        }
        let class = vtop_state::VerificationClass::Strong;
        ledger.mark_verified(id, class).await.unwrap();
        let row = Unsettled::commit_failed(id, &SourceType::File, source_name);
        engine.unsettled.push(row);
        rig.pass_unforced().await;
        let row = rig.engine().store.get_batch(&copy.batch_id).await.unwrap();
        let state = row.map(|row| row.state);
        assert_eq!(state, Some(BatchState::Superseded), "{at}: a copy");
        assert_eq!(rig.engine().owed.to_close(), 0, "{at}: not closed");
        assert_closed_for_good(&mut rig, &at).await;
    }
}

/// A short file fails, is truncated and written anew, and fails up to the same
/// byte. Its first page has another length by then, so nothing shows that the
/// two ranges are one: the new content is archived, and only the old one lost.
#[tokio::test]
async fn a_short_file_written_anew_that_fails_at_the_same_byte_is_archived() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::SyslogSpool] {
        let source_type = source.source_type();
        let mut rig = rig(source, "owed-short", 2).await;
        rig.hold_no_file();
        for (nth, group) in [(1, "old"), (2, "new")] {
            let gate = rig.fail_next();
            rig.write(APP, group, 2).await;
            if nth == 1 {
                // The page is longer than the range.
                let file = std::fs::File::options().append(true).open(rig.path(APP));
                file.unwrap().write_all(b"not a line yet").unwrap();
            }
            rig.pass_unforced().await;
            assert_eq!(rig.rows().await.len(), nth, "{source:?}: one batch");
            lock_out(&rig.path(APP));
            gate.add_permits(1_000_000);
            rig.passes_until("the batch failed", |rows| {
                let is_failed = |r: &&BatchRecord| {
                    matches!(r.state, BatchState::Failed | BatchState::ReplayRequired)
                };
                rows.iter().filter(is_failed).count() == nth
            })
            .await;
            rig.pass_until_none_is_under_way().await;
            let owed = rig.engine().ranges_owed(&source_type);
            assert_eq!(owed, nth, "{source:?}: two contents count as one range");
            rig.engine().owed.put_off();
            let_in(&rig.path(APP));
            if nth == 1 {
                let file = std::fs::File::options().write(true).open(rig.path(APP));
                file.unwrap().set_len(0).unwrap();
                rig.pass_unforced().await;
            }
        }
        rig.settle().await;
        assert_eq!(rig.lines_lost().await, ["old"], "{source:?}");
        assert_eq!(rig.refused(), 1, "{source:?}: the old one is named");
        let twice = rig.groups(|copies| copies > 1).await;
        assert_eq!(twice, Vec::<String>::new(), "{source:?}");
    }
}

/// A range failed, later ones of its file are committed, the file was rotated,
/// and the new file at the path has more batches than the ledger looks through
/// for the newest one of a file. The range was archived nowhere. It is archived
/// once, by an engine that runs on and by the next start, also from the rows that
/// v0.12 left. The engine looks through a hundredth of what it does look through.
#[tokio::test]
async fn a_range_whose_file_was_rotated_long_ago_is_archived_once() {
    if no_mode_stops_us() {
        return;
    }
    const PAGE: u32 = 100;
    const CROWD: usize = 101;
    let mut wrong = Vec::new();
    for source in [Source::File, Source::WholeFile] {
        for (starts, v0_12) in [(true, false), (true, true), (false, false)] {
            let mut rig = rig(source, "owed-crowded", 2).await;
            rig.leave_behind(APP, "failed", 2, "above", true).await;
            rotate(&rig.path(APP));
            for _ in 0..2 {
                rig.write(APP, "new", 1).await;
                rig.pass_unforced().await;
            }
            rig.pass_unforced().await;
            assert_eq!(rig.lines_lost().await, ["failed"], "{source:?}");
            if starts {
                rig.stop();
            }
            rig.crowd_the_path(CROWD).await;
            if v0_12 {
                rig.as_v0_12_wrote_them().await;
            }
            let_in(&rig.path("app.log.1"));
            if starts {
                let mut engine = rig.new_engine().await;
                engine.owed.rows_of_a_page = PAGE;
                rig.recover(engine).await;
            } else {
                rig.engine().owed.rows_of_a_page = PAGE;
            }
            let until = Instant::now() + Duration::from_secs(20);
            while !rig.lines_lost().await.is_empty() && Instant::now() < until {
                let _ = rig.pass(false).await;
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
            rig.settle().await;
            let lost = rig.lines_lost().await;
            let twice = rig.groups(|copies| copies > 1).await;
            let refused = rig.refused();
            if (lost.len(), twice.len(), refused) != (0, 0, 0) {
                wrong.push(format!(
                    "{source:?}, starts: {starts}, v0.12: {v0_12}: lost {lost:?}, twice \
                     {twice:?}, refused {refused}, named {:?}",
                    alarms(&rig)
                ));
            }
        }
    }
    assert!(wrong.is_empty(), "{wrong:#?}");
}

/// The same, and no pass has time to go through all of the path. The search goes
/// on in the next one. Until it is over the range is neither handed back nor
/// given up, and the log names it like any other that does not get archived.
#[tokio::test]
async fn a_range_waits_for_the_last_batch_of_its_file_to_be_found() {
    if no_mode_stops_us() {
        return;
    }
    const NOT_FOUND: &str = "was not found yet: the state store has very many batches";
    const NAMED: &str = "failed and could not be read again for";
    for source in [Source::File, Source::WholeFile] {
        let at = format!("{source:?}");
        let mut rig = rig(source, "owed-crowded-slow", 2).await;
        let (logs, _capturing) = CapturedLogs::start_at(tracing::Level::INFO);
        rig.logs = logs;
        rig.leave_behind(APP, "failed", 2, "above", true).await;
        rotate(&rig.path(APP));
        for _ in 0..2 {
            rig.write(APP, "new", 1).await;
            rig.pass_unforced().await;
        }
        rig.pass_unforced().await;
        assert_eq!(rig.lines_lost().await, ["failed"], "{at}");
        rig.crowd_the_path(450).await;
        rig.engine().owed.rows_of_a_page = 100;
        rig.engine().owed.patience = Duration::ZERO;
        rig.engine().owed.report_after = Duration::ZERO;
        let_in(&rig.path("app.log.1"));
        let refused = rig.refused();
        let mut waited = 0;
        let until = Instant::now() + Duration::from_secs(60);
        while !rig.lines_lost().await.is_empty() && Instant::now() < until {
            let _ = rig.pass(false).await;
            tokio::time::sleep(Duration::from_millis(200)).await;
            let is_owed = rig.engine().ranges_owed(&source.source_type()) == 1;
            waited += usize::from(is_owed && times(&rig, NOT_FOUND) > 0);
        }
        // Five pages, one for each try.
        assert!(waited >= 4, "{at}: {waited}");
        assert_eq!(times(&rig, NOT_FOUND), 1, "{at}");
        assert_eq!(times(&rig, NAMED), 1, "{at}");
        // Because of that, and not after a hand-back that came to nothing.
        let why = times(&rig, "was not found yet in the state store");
        assert_eq!(why, 1, "{at}: another reason");
        assert_eq!(rig.refused(), refused + 1, "{at}");
        rig.settle().await;
        rig.assert_once(&at).await;
    }
}

/// The last batch of a file was archived, and the ledger did not record it at
/// first. Meanwhile the engine looks for the newest one of the file, and passes the
/// place of that batch. When it is recorded, the search begins again: with what it
/// had, a batch further down is taken for the newest one, and a range between the
/// two is handed back to a source that is past it. One time a page gets no answer
/// just before. And one time the batch waited for the object store.
#[tokio::test]
async fn a_batch_recorded_late_begins_the_search_again() {
    if no_mode_stops_us() {
        return;
    }
    for source in [Source::File, Source::WholeFile] {
        for case in [
            "a page is refused",
            "plain",
            "settles first",
            "waits for the store",
        ] {
            let at = format!("{source:?}, {case}");
            let waits_for_the_store = case == "waits for the store";
            let mut rig = rig(source, "owed-late", 2).await;
            let is_committed = |row: &BatchRecord| row.state == BatchState::SourceCommitted;
            for _ in 0..2 {
                rig.write(APP, "first", 1).await;
                rig.pass_unforced().await;
            }
            rig.passes_until("the first lines are committed", |rows| {
                rows.iter().any(is_committed)
            })
            .await;
            let first = rig.rows().await.remove(0);
            rig.leave_behind(APP, "failed", 2, "above", true).await;
            let mut rows = rig.rows().await;
            rows.retain(|row| is_committed(row) && row.batch_id != first.batch_id);
            let above = rows.remove(0);
            assert!(rows.is_empty(), "{at}: {rows:?}");
            rotate(&rig.path(APP));
            for _ in 0..2 {
                rig.write(APP, "new", 1).await;
                rig.pass_unforced().await;
            }
            rig.passes_until("the new file is committed", |rows| {
                rows.iter().filter(|row| is_committed(row)).count() == 3
            })
            .await;
            rig.pass_until_none_is_under_way().await;
            assert_eq!(rig.lines_lost().await, ["failed"], "{at}");
            // Batches of the new file above that last batch, and 200 of them below.
            rig.crowd_the_path(600).await;
            let just_after = first.created_at.parse::<chrono::DateTime<Utc>>().unwrap()
                + chrono::Duration::nanoseconds(1);
            let just_after = just_after.format("%Y-%m-%dT%H:%M:%S%.9f+00:00").to_string();
            assert_eq!(just_after.len(), above.created_at.len(), "{at}");
            assert!(just_after < above.created_at, "{at}");
            let id = above.batch_id.replace('\'', "''");
            rig.on_the_ledger(format!(
                "UPDATE batches SET created_at = '{just_after}' \
                    WHERE batch_id LIKE '%-crowd-1__' OR batch_id LIKE '%-crowd-2__'; \
                 UPDATE batches SET state = 'verified' WHERE batch_id = '{id}';"
            ))
            .await;
            let engine = rig.engine();
            // The store does not answer about it.
            let no_answer = engine.late.hang();
            if waits_for_the_store {
                engine.hold_for_the_store(&above, None);
            } else {
                let mut held = Unsettled::commit_failed(
                    &above.batch_id,
                    &source.source_type(),
                    &above.source_name,
                );
                // The next pass does not try to record it.
                held.held_back = true;
                held.committed_at_hold = Some(i128::MAX);
                engine.unsettled.push(held);
            }
            engine.owed.rows_of_a_page = 100;
            engine.owed.patience = Duration::ZERO;
            engine.owed.last_patience = Duration::ZERO;
            let ledger = FaultyLedger::install(engine, &[]).await;
            let_in(&rig.path("app.log.1"));
            let is_past = |row: &BatchRecord| {
                let to = ledger.paged_to.lock().unwrap().clone();
                to.is_some_and(|to| to < (row.created_at.clone(), row.batch_id.clone()))
            };
            let until = Instant::now() + Duration::from_secs(60);
            while !is_past(&above) {
                assert!(Instant::now() < until, "{at}: the search does not get on");
                let _ = rig.pass(true).await;
            }
            assert!(!is_past(&first), "{at}: the search is over");
            assert_eq!(rig.engine().ranges_owed(&source.source_type()), 1, "{at}");
            let source_type = source.source_type();
            let waits =
                |engine: &Engine| engine.unsettled.len() + engine.batches_waiting(&source_type);
            assert_eq!(waits(rig.engine()), 1, "{at}: it is recorded");
            if case == "a page is refused" {
                ledger.armed.lock().unwrap().push(LedgerWrite::Page);
                let _ = rig.pass(true).await;
                assert!(ledger.armed.lock().unwrap().is_empty(), "{at}: not asked");
            }
            rig.on_the_ledger(format!(
                "UPDATE batches SET state = 'source_committed' WHERE batch_id = '{id}';"
            ))
            .await;
            if waits_for_the_store {
                let engine = rig.engine();
                engine.act_on_an_early_answer(&source_type).await;
            } else if case == "settles first" {
                rig.engine().owed.put_off();
                rig.pass_unforced().await;
            }
            if waits_for_the_store || case == "settles first" {
                assert_eq!(waits(rig.engine()), 0, "{at}: it is not settled");
                assert_eq!(rig.lines_lost().await, ["failed"], "{at}");
            }
            drop(no_answer);
            let until = Instant::now() + Duration::from_secs(20);
            while !rig.lines_lost().await.is_empty() && Instant::now() < until {
                let _ = rig.pass(true).await;
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            rig.settle().await;
            rig.assert_once(&at).await;
            assert_eq!(rig.refused(), 0, "{at}");
        }
    }
}

/// The real source, but the first time it is asked after a hand-back it does not
/// say where it reads on, as when the file was renamed just then.
struct SaysNothing {
    inner: Box<dyn SourceAdapter>,
    is_silent: std::sync::atomic::AtomicBool,
}

impl SaysNothing {
    fn install(engine: &mut Engine, source_type: &SourceType) {
        let silent = SaysNothing {
            inner: engine.adapters.remove(source_type).unwrap(),
            is_silent: false.into(),
        };
        engine
            .adapters
            .insert(source_type.clone(), Box::new(silent));
    }
}

#[async_trait::async_trait]
impl SourceAdapter for SaysNothing {
    async fn discover_sources(&self) -> Result<Vec<DiscoveredSource>, VtopError> {
        self.inner.discover_sources().await
    }
    async fn read_batch_candidates(
        &mut self,
        source: &DiscoveredSource,
        max_records: usize,
        max_bytes: usize,
        max_wait: Duration,
    ) -> Result<Vec<ReadResult>, VtopError> {
        self.inner
            .read_batch_candidates(source, max_records, max_bytes, max_wait)
            .await
    }
    async fn read_all_batch_candidates(
        &mut self,
        sources: &[DiscoveredSource],
        max_records: usize,
        max_bytes: usize,
        max_wait: Duration,
    ) -> Result<vtop_adapters::base::AdapterReadReport, VtopError> {
        self.inner
            .read_all_batch_candidates(sources, max_records, max_bytes, max_wait)
            .await
    }
    async fn commit_progress(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
        self.inner.commit_progress(marker).await
    }
    async fn replay_from_marker(&mut self, marker: &ProgressMarker) -> Result<(), VtopError> {
        self.inner.replay_from_marker(marker).await
    }
    async fn replay_from_markers(
        &mut self,
        markers: &[ProgressMarker],
    ) -> Vec<Result<(), VtopError>> {
        let handed_back = self.inner.replay_from_markers(markers).await;
        *self.is_silent.get_mut() = true;
        handed_back
    }
    fn read_position(&self, marker: &ProgressMarker) -> Option<i128> {
        let is_silent = &self.is_silent;
        if is_silent.swap(false, std::sync::atomic::Ordering::Relaxed) {
            return None;
        }
        self.inner.read_position(marker)
    }
    fn committed_through(&self, marker: &ProgressMarker) -> Option<i128> {
        self.inner.committed_through(marker)
    }
    async fn reach_range(&self, start: &ProgressMarker, end: &ProgressMarker) -> Option<Reached> {
        self.inner.reach_range(start, end).await
    }
    fn source_replaced(&self, marker: &ProgressMarker) -> bool {
        self.inner.source_replaced(marker)
    }
    fn bound_replays(&mut self, ranges: &[vtop_adapters::ReplayRange]) -> Vec<bool> {
        self.inner.bound_replays(ranges)
    }
    fn source_type(&self) -> SourceType {
        self.inner.source_type()
    }
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self.inner.as_any_mut()
    }
}

/// Two engines on one ledger, and the other one has a batch of the file under way
/// that it made before. It commits that batch when this start has looked for the
/// newest one of the file. Of a rotated file the start then reads how far it is
/// archived, and reads on above that batch. What failed below it is archived once
/// all the same: the start looks again. A file or a spool at its path is read from
/// before the range, and that batch a second time: into the same object, if it is
/// cut as before and in the same hour.
#[tokio::test]
async fn a_batch_that_another_engine_commits_during_a_start_hides_no_range() {
    if no_mode_stops_us() {
        return;
    }
    for (source, rotates, is_silent) in [
        (Source::File, true, false),
        (Source::File, true, true),
        (Source::File, false, false),
        (Source::WholeFile, true, false),
        (Source::WholeFile, false, false),
        (Source::SyslogSpool, false, false),
    ] {
        let at = format!("{source:?}, rotated: {rotates}, silent: {is_silent}");
        let mut rig = rig(source, "owed-two-engines", 2).await;
        rig.leave_behind(APP, "failed", 2, "above", true).await;
        if rotates {
            rotate(&rig.path(APP));
            for _ in 0..2 {
                rig.write(APP, "new", 1).await;
                rig.pass_unforced().await;
            }
            rig.pass_unforced().await;
        }
        assert_eq!(rig.lines_lost().await, ["failed"], "{at}");
        // The batch above the failed one is the first that was committed.
        let mut rows = rig.rows().await;
        rows.retain(|row| row.state == BatchState::SourceCommitted);
        rows.sort_by(|a, b| (&a.created_at, &a.batch_id).cmp(&(&b.created_at, &b.batch_id)));
        let id = rows[0].batch_id.replace('\'', "''");
        assert!(start_position(&rows[0].progress_start) > 0, "{at}");
        rig.stop();
        rig.on_the_ledger(format!(
            "UPDATE batches SET state = 'verified', owner = 'another-engine', \
                 lease_expires_at = '2999-01-01T00:00:00.000000000+00:00' WHERE batch_id = '{id}';"
        ))
        .await;
        let_in(&rig.path(if rotates { "app.log.1" } else { APP }));
        let mut engine = rig.new_engine().await;
        if is_silent {
            SaysNothing::install(&mut engine, &SourceType::File);
        }
        let ledger = FaultyLedger::install(&mut engine, &[]).await;
        let cfg = rig.cfg.clone();
        *ledger.after_newest.lock().await = Some(Box::pin(async move {
            let commit = "UPDATE batches SET state = 'source_committed' WHERE batch_id = ";
            change_ledger(&cfg, format!("{commit}'{id}';")).await;
        }));
        rig.recover(engine).await;
        let has_run = ledger.after_newest.lock().await.is_none();
        assert!(has_run, "{at}: not committed while the engine started");
        rig.settle().await;
        if rotates {
            rig.assert_once(&at).await;
        } else {
            assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}: lost");
            let twice = rig.groups(|copies| copies > 1).await;
            assert!(
                twice.iter().all(|group| group == "above"),
                "{at}: {twice:?}"
            );
        }
        assert_eq!(rig.refused(), 0, "{at}");
    }
}

/// The engine has committed a file past a failed range, and the rows of its
/// commits were pruned. The source takes the range back and does not read it: it
/// never goes below what it committed. The range stays owed and is named, and the
/// next batch of the file, or the next start, gets it archived. So it is when the
/// file was rotated and the source still has it open, and when the source does not
/// say where it reads on.
#[tokio::test]
async fn a_range_below_a_commit_whose_row_was_pruned_stays_owed() {
    if no_mode_stops_us() {
        return;
    }
    const NAMED: &str = "failed and could not be read again for";
    let committed = |rows: Vec<BatchRecord>| -> Vec<String> {
        rows.iter()
            .filter(|row| row.state == BatchState::SourceCommitted)
            .map(|row| format!("'{}'", row.batch_id.replace('\'', "''")))
            .collect()
    };
    for source in [Source::File, Source::WholeFile, Source::SyslogSpool] {
        for (rotates, starts, is_silent) in [
            (false, false, false),
            (false, false, true),
            (false, true, false),
            (true, false, false),
            (true, false, true),
            (true, true, false),
        ] {
            if rotates && matches!(source, Source::SyslogSpool) {
                continue;
            }
            let at =
                format!("{source:?}, rotates: {rotates}, starts: {starts}, silent: {is_silent}");
            let mut rig = rig(source, "owed-pruned", 2).await;
            rig.leave_behind(APP, "failed", 2, "above", true).await;
            // Read on in the file that can be opened again, before the range is tried.
            rig.engine().owed.put_off();
            let_in(&rig.path(APP));
            rig.make_room();
            let before = committed(rig.rows().await).len();
            for _ in 0..2 {
                rig.write(APP, "next", 1).await;
                rig.pass_unforced().await;
            }
            rig.passes_until("the next lines are committed", |rows| {
                let is_committed = |r: &&BatchRecord| r.state == BatchState::SourceCommitted;
                rows.iter().filter(is_committed).count() > before
            })
            .await;
            rig.pass_until_none_is_under_way().await;
            assert_eq!(rig.lines_lost().await, ["failed"], "{at}");
            // For the engine the same as rows that are gone. They come back for the
            // count at the end.
            let ids = committed(rig.rows().await).join(", ");
            let set =
                |state| format!("UPDATE batches SET state = '{state}' WHERE batch_id IN ({ids});");
            if rotates {
                rotate(&rig.path(APP));
                let before = committed(rig.rows().await).len();
                for _ in 0..2 {
                    rig.write(APP, "new", 1).await;
                    rig.pass_unforced().await;
                }
                rig.passes_until("the new file is committed", |rows| {
                    let is_committed = |r: &&BatchRecord| r.state == BatchState::SourceCommitted;
                    rows.iter().filter(is_committed).count() > before
                })
                .await;
                rig.pass_until_none_is_under_way().await;
            }
            rig.on_the_ledger(set("superseded")).await;
            let known = committed(rig.rows().await);
            rig.engine().owed.report_after = Duration::ZERO;
            if is_silent {
                SaysNothing::install(rig.engine(), &source.source_type());
            }
            let refused = rig.refused();
            for _ in 0..3 {
                rig.pass(true).await.unwrap();
            }
            assert_eq!(rig.engine().ranges_owed(&source.source_type()), 1, "{at}");
            assert_eq!(committed(rig.rows().await), known, "{at}: read again");
            assert_eq!(times(&rig, NAMED), 1, "{at}");
            assert_eq!(rig.refused(), refused + 1, "{at}");
            if starts {
                rig.restart().await;
            } else {
                // Its writer goes on in the file it has open.
                rig.write(if rotates { "app.log.1" } else { APP }, "last", 2)
                    .await;
            }
            rig.settle().await;
            rig.on_the_ledger(set("verified") + &set("source_committed"))
                .await;
            assert_eq!(rig.lines_lost().await, Vec::<String>::new(), "{at}: lost");
            // A start has no row of the file, and reads it from its first byte.
            if !starts {
                rig.assert_once(&at).await;
            }
        }
    }
}
